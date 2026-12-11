package rabbitmq

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.laravel.com/queue"
)

const attemptsHeader = "x-laravel-attempts"
const deliveryTimeHeader = "x-opt-delivery-time"

// Driver is a queue.Driver backed by RabbitMQ 4.4+ quorum queues. Its zero
// value is not usable. New does not connect; Ping checks topology on demand.
type Driver struct {
	cfg                     Config
	publisher, consumer     *lane
	reservations, publishes chan struct{}
	done                    chan struct{}
	closeOnce               sync.Once
	poolMu                  sync.Mutex
	idle                    chan *publishChannel
	metrics                 counters
	paused                  atomic.Bool
	prefetchGate            chan struct{}
	stream                  *prefetchStream
}

var _ queue.Driver = (*Driver)(nil)
var _ queue.BulkPusher = (*Driver)(nil)
var _ io.Closer = (*Driver)(nil)

func New(cfg Config) (*Driver, error) {
	cfg, err := cfg.normalized()
	if err != nil {
		return nil, err
	}
	return &Driver{cfg: cfg, publisher: newLane(cfg), consumer: newLane(cfg), reservations: make(chan struct{}, cfg.MaxReservations), publishes: make(chan struct{}, cfg.MaxConcurrentPublishes), done: make(chan struct{}), prefetchGate: make(chan struct{}, 1), idle: make(chan *publishChannel, cfg.MaxConcurrentPublishes)}, nil
}
func (d *Driver) Close() error {
	d.closeOnce.Do(func() {
		close(d.done)
		d.publisher.close()
		d.consumer.close()
		d.poolMu.Lock()
		defer d.poolMu.Unlock()
		for {
			select {
			case <-d.idle:
			default:
				return
			}
		}
	})
	return nil
}
func (d *Driver) timeout(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, d.cfg.OperationTimeout)
}
func acquire(ctx context.Context, closed <-chan struct{}, slots chan struct{}) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-closed:
		return ErrClosed
	default:
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-closed:
		return ErrClosed
	case slots <- struct{}{}:
		return nil
	}
}
func declare(ctx context.Context, g *generation, ch *amqp.Channel, name string) error {
	// Disable the broker's implicit delivery limit; Laravel owns retry exhaustion.
	// External policies (TTL/length limits) remain an operator responsibility.
	_, err := call(ctx, g, func() (amqp.Queue, error) {
		return ch.QueueDeclare(name, true, false, false, false, amqp.Table{"x-queue-type": "quorum", "x-delivery-limit": int32(-1)})
	})
	return err
}
func (d *Driver) Ping(ctx context.Context) error {
	ctx, cancel := d.timeout(ctx)
	defer cancel()
	g, err := d.publisher.get(ctx)
	if err != nil {
		return err
	}
	ch, err := openChannel(ctx, g)
	if err != nil {
		return err
	}
	defer closeChannel(g, ch, d.cfg.OperationTimeout)
	for _, q := range d.cfg.Queues {
		n, _ := d.cfg.physical(q)
		if err := declare(ctx, g, ch, n); err != nil {
			return err
		}
		if d.cfg.DeadLetter {
			if err := declare(ctx, g, ch, n+".dead"); err != nil {
				return err
			}
		}
	}
	return nil
}
func (d *Driver) Push(ctx context.Context, name string, payload []byte, delay time.Duration) error {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return err
	}
	return d.publish(ctx, name, payload, delay, 0, hex.EncodeToString(id[:]))
}

func (d *Driver) validatePayload(p []byte, delay time.Duration) error {
	if len(p) == 0 || len(p) > d.cfg.MaxPayloadBytes || delay < 0 {
		return ErrInvalidConfig
	}
	return nil
}
func publishMessage(payload []byte, delay time.Duration, attempts int, id string, now time.Time) amqp.Publishing {
	h := amqp.Table{attemptsHeader: int64(attempts)}
	if delay > 0 {
		ms := delay / time.Millisecond
		if delay%time.Millisecond != 0 {
			ms++
		}
		h[deliveryTimeHeader] = now.UnixMilli() + int64(ms) + 1
	}
	return amqp.Publishing{Headers: h, DeliveryMode: amqp.Persistent, ContentType: "application/json", MessageId: id, Timestamp: now, Body: payload}
}

// Reserve defaults to priority-ordered basic.get. An explicitly configured
// single-queue Prefetch uses a bounded shared streaming consumer instead.
// When capacity is exhausted, wait only for cancellation or a free slot.
func (d *Driver) Reserve(ctx context.Context, names []string) (queue.Reserved, error) {
	if len(names) == 0 {
		return nil, nil
	}
	select {
	case <-d.done:
		return nil, ErrClosed
	default:
	}
	if d.paused.Load() {
		return nil, ErrReservationsPaused
	}
	for _, n := range names {
		if _, err := d.cfg.physical(n); err != nil {
			return nil, err
		}
	}
	if d.cfg.Prefetch > 0 {
		if len(names) != 1 {
			return nil, ErrInvalidConfig
		}
		return d.reservePrefetched(ctx, names[0])
	}
	if err := acquire(ctx, d.done, d.reservations); err != nil {
		return nil, err
	}
	owned := false
	defer func() {
		if !owned {
			<-d.reservations
		}
	}()
	if d.paused.Load() {
		return nil, ErrReservationsPaused
	}
	op, cancel := d.timeout(ctx)
	defer cancel()
	g, err := d.consumer.get(op)
	if err != nil {
		return nil, err
	}
	ch, err := openChannel(op, g)
	if err != nil {
		return nil, err
	}
	defer func() {
		if !owned && !ch.IsClosed() {
			closeChannel(g, ch, d.cfg.OperationTimeout)
		}
	}()
	for _, n := range names {
		physical, _ := d.cfg.physical(n)
		if err := declare(op, g, ch, physical); err != nil {
			return nil, err
		}
		type fetched struct {
			delivery amqp.Delivery
			ok       bool
		}
		f, err := call(op, g, func() (fetched, error) { m, ok, e := ch.Get(physical, false); return fetched{m, ok}, e })
		if err != nil {
			return nil, err
		}
		if !f.ok {
			continue
		}
		attempts, err := deliveryAttempts(f.delivery.Headers)
		if err != nil {
			return nil, err
		}
		j := newReservation(d, g, ch, n, f.delivery, attempts)
		owned = true
		if d.cfg.DeadLetter {
			return &deadReservation{reservation: j}, nil
		}
		return j, nil
	}
	// Close the channel before the short idle wait.
	closeChannel(g, ch, d.cfg.OperationTimeout)
	timer := time.NewTimer(d.cfg.PollInterval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-d.done:
		return nil, ErrClosed
	case <-timer.C:
		return nil, nil
	}
}

// Clear is intentionally opt-in: AMQP purge does not revoke deliveries on
// other channels. Broker delayed-message purge semantics may differ. Stop
// workers before clearing, and use broker tooling for full destructive purge.
func (d *Driver) Clear(ctx context.Context, name string) (int64, error) {
	if !d.cfg.AllowPartialClear {
		return 0, ErrPartialClear
	}
	physical, err := d.cfg.physical(name)
	if err != nil {
		return 0, err
	}
	ctx, cancel := d.timeout(ctx)
	defer cancel()
	g, err := d.publisher.get(ctx)
	if err != nil {
		return 0, err
	}
	ch, err := openChannel(ctx, g)
	if err != nil {
		return 0, err
	}
	defer closeChannel(g, ch, d.cfg.OperationTimeout)
	if err := declare(ctx, g, ch, physical); err != nil {
		return 0, err
	}
	n, err := call(ctx, g, func() (int, error) { return ch.QueuePurge(physical, false) })
	return int64(n), err
}
func deliveryAttempts(headers amqp.Table) (int, error) {
	base, err := headerCount(headers, attemptsHeader)
	if err != nil {
		return 0, err
	}
	// RabbitMQ 4.3+ distinguishes acquisition from failed delivery.
	// x-acquired-count starts at zero and also covers explicit returns
	// and cluster partitions; fall back to the legacy failure count.
	countHeader := "x-delivery-count"
	if _, ok := headers["x-acquired-count"]; ok {
		countHeader = "x-acquired-count"
	}
	retries, err := headerCount(headers, countHeader)
	if err != nil {
		return 0, err
	}
	max := int64(int(^uint(0) >> 1))
	if base > max-retries-1 {
		return 0, errors.New("rabbitmq: attempts overflow")
	}
	return int(base + retries + 1), nil
}
func headerCount(headers amqp.Table, key string) (int64, error) {
	v, ok := headers[key]
	if !ok {
		return 0, nil
	}
	var n int64
	switch v := v.(type) {
	case int8:
		n = int64(v)
	case int16:
		n = int64(v)
	case int32:
		n = int64(v)
	case int64:
		n = v
	case int:
		n = int64(v)
	default:
		return 0, fmt.Errorf("rabbitmq: invalid count header %s", key)
	}
	if n < 0 {
		return 0, fmt.Errorf("rabbitmq: negative count header %s", key)
	}
	return n, nil
}
