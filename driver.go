package rabbitmq

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sync"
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
}

var _ queue.Driver = (*Driver)(nil)
var _ queue.BulkPusher = (*Driver)(nil)
var _ io.Closer = (*Driver)(nil)

func New(cfg Config) (*Driver, error) {
	cfg, err := cfg.normalized()
	if err != nil {
		return nil, err
	}
	return &Driver{cfg: cfg, publisher: newLane(cfg), consumer: newLane(cfg), reservations: make(chan struct{}, cfg.MaxReservations), publishes: make(chan struct{}, cfg.MaxConcurrentPublishes), done: make(chan struct{})}, nil
}
func (d *Driver) Close() error {
	d.closeOnce.Do(func() { close(d.done); d.publisher.close(); d.consumer.close() })
	return nil
}
func (d *Driver) timeout(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, d.cfg.OperationTimeout)
}
func acquire(ctx context.Context, closed <-chan struct{}, slots chan struct{}) error {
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

// PushBulk preserves submission order within this call. A failure can leave
// the confirmed prefix stored. It is not an atomic batch.
func (d *Driver) PushBulk(ctx context.Context, name string, payloads [][]byte) error {
	if _, err := d.cfg.physical(name); err != nil {
		return err
	}
	for _, p := range payloads {
		if err := d.validatePayload(p, 0); err != nil {
			return err
		}
	}
	for i, p := range payloads {
		if err := d.Push(ctx, name, p, 0); err != nil {
			return fmt.Errorf("rabbitmq: bulk item %d: %w", i, err)
		}
	}
	return nil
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
func (d *Driver) publish(ctx context.Context, name string, payload []byte, delay time.Duration, attempts int, id string) error {
	physical, err := d.cfg.physical(name)
	if err != nil {
		return err
	}
	if err := d.validatePayload(payload, delay); err != nil {
		return err
	}
	ctx, cancel := d.timeout(ctx)
	defer cancel()
	if err := acquire(ctx, d.done, d.publishes); err != nil {
		return err
	}
	defer func() { <-d.publishes }()
	g, err := d.publisher.get(ctx)
	if err != nil {
		return err
	}
	ch, err := openChannel(ctx, g)
	if err != nil {
		return err
	}
	defer closeChannel(g, ch, d.cfg.OperationTimeout)
	if err := declare(ctx, g, ch, physical); err != nil {
		return err
	}
	attempted := false
	err = void(ctx, g, func() error {
		if err := ch.Confirm(false); err != nil {
			return err
		}
		// One outstanding publish per channel. Buffered Return is registered before
		// publish; the client's synchronous frame dispatch delivers a mandatory
		// return before the subsequent confirm. A confirm alone is not routing proof.
		returned := ch.NotifyReturn(make(chan amqp.Return, 1))
		confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 1))
		attempted = true
		if err := ch.PublishWithContext(ctx, "", physical, true, false, publishMessage(payload, delay, attempts, id, time.Now())); err != nil {
			return fmt.Errorf("%w: %w", ErrPublishUncertain, err)
		}
		select {
		case ret, ok := <-returned:
			if ok {
				return fmt.Errorf("%w: code %d", ErrUnroutable, ret.ReplyCode)
			}
			return ErrPublishUncertain
		case confirm, ok := <-confirms:
			select {
			case ret, ok := <-returned:
				if ok {
					return fmt.Errorf("%w: code %d", ErrUnroutable, ret.ReplyCode)
				}
			default:
			}
			if !ok {
				return ErrPublishUncertain
			}
			if !confirm.Ack {
				return ErrPublishNack
			}
			return nil
		case <-ctx.Done():
			return fmt.Errorf("%w: %w", ErrPublishUncertain, ctx.Err())
		}
	})
	if attempted && err != nil && !errors.Is(err, ErrPublishNack) && !errors.Is(err, ErrUnroutable) && !errors.Is(err, ErrPublishUncertain) {
		return fmt.Errorf("%w: %w", ErrPublishUncertain, err)
	}
	return err
}

// Reserve uses basic.get in the requested priority order. No prefetch means
// lower-priority messages are not invisibly reserved. When capacity is exhausted
// it waits only until ctx is canceled or a reservation slot is freed.
func (d *Driver) Reserve(ctx context.Context, names []string) (queue.Reserved, error) {
	if len(names) == 0 {
		return nil, nil
	}
	for _, n := range names {
		if _, err := d.cfg.physical(n); err != nil {
			return nil, err
		}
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
	retries, err := headerCount(headers, "x-delivery-count")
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
