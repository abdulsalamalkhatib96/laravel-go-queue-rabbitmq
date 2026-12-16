package rabbitmq

import (
	"context"
	"fmt"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.laravel.com/queue"
)

// reservation owns one delivery on its original channel. In opt-in prefetch
// mode the channel is shared; losing that stream invalidates its handles.
type reservation struct {
	driver   *Driver
	g        *generation
	ch       *amqp.Channel
	name     string
	delivery amqp.Delivery
	stream   *prefetchStream
	attempts int
	mu       sync.Mutex
	deadline time.Time
	timer    *time.Timer
	settled  bool
	done     chan struct{}
}

var _ queue.Reserved = (*reservation)(nil)

func newReservation(d *Driver, g *generation, ch *amqp.Channel, name string, delivery amqp.Delivery, attempts int, stream ...*prefetchStream) *reservation {
	j := &reservation{driver: d, g: g, ch: ch, name: name, delivery: delivery, attempts: attempts, deadline: time.Now().Add(queue.Lease), done: make(chan struct{})}
	invalidated := g.done
	if len(stream) != 0 && stream[0] != nil {
		j.stream = stream[0]
		invalidated = j.stream.done
	}
	d.metrics.reserved.Add(1)
	d.metrics.active.Add(1)
	j.timer = time.AfterFunc(queue.Lease, j.expire)
	go func() {
		select {
		case <-invalidated:
			j.mu.Lock()
			j.finish()
			j.mu.Unlock()
		case <-j.done:
		}
	}()
	return j
}
func (j *reservation) Queue() string   { return j.name }
func (j *reservation) Payload() []byte { return append([]byte(nil), j.delivery.Body...) }
func (j *reservation) Attempts() int   { return j.attempts }

// finish is called under mu exactly once. Closing a channel returns an unacked
// delivery to the broker. Acknowledged messages are not returned.
func (j *reservation) finish() { j.finishWithRequeue(true) }

func (j *reservation) finishWithRequeue(requeue bool) {
	if j.settled {
		return
	}
	j.settled = true
	close(j.done)
	j.timer.Stop()
	if j.stream != nil {
		if requeue {
			j.stream.invalidate()
		}
	} else if j.g.alive() && !j.ch.IsClosed() {
		closeChannel(j.g, j.ch, j.driver.cfg.OperationTimeout)
	}
	<-j.driver.reservations
	j.driver.metrics.active.Add(-1)
}
func (j *reservation) live() bool {
	if j.settled {
		return false
	}
	if (j.stream != nil && !j.stream.alive()) || j.ch.IsClosed() || !j.g.alive() || !time.Now().Before(j.deadline) {
		j.finish()
		return false
	}
	select {
	case <-j.driver.done:
		j.finish()
		return false
	default:
		return true
	}
}
func (j *reservation) expire() {
	j.mu.Lock()
	defer j.mu.Unlock()
	if !j.live() {
		return
	}
	// A renewal may have moved the deadline while an earlier timer fired.
	j.timer.Reset(time.Until(j.deadline))
}
func (j *reservation) Renew(ctx context.Context) (bool, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if !j.live() {
		return false, nil
	}
	j.deadline = time.Now().Add(queue.Lease)
	j.timer.Reset(queue.Lease)
	return true, nil
}
func (j *reservation) Delete(ctx context.Context) (bool, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if !j.live() {
		return false, nil
	}
	return j.ack(ctx)
}
func (j *reservation) ack(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithDeadline(ctx, j.deadline)
	defer cancel()
	ctx, stop := j.driver.timeout(ctx)
	defer stop()
	// Serialize the complete ACK + ordering RPC on a shared channel. No
	// channel close is evidence of a successful ACK, since Close is idempotent.
	perform := func() error {
		if !time.Now().Before(j.deadline) {
			return context.DeadlineExceeded
		}
		select {
		case <-j.driver.done:
			return ErrClosed
		default:
		}
		physical, err := j.driver.cfg.physical(j.name)
		if err != nil {
			return err
		}
		return acknowledge(ctx, j.g, j.ch, j.delivery, physical)
	}
	var err error
	if j.stream == nil {
		err = perform()
	} else {
		err = j.stream.settle(ctx, perform)
	}
	j.finishWithRequeue(err != nil)
	if err != nil {
		j.driver.metrics.settlementErrors.Add(1)
		return false, fmt.Errorf("rabbitmq: settlement outcome uncertain: %w", err)
	}
	j.driver.metrics.acked.Add(1)
	return true, nil
}
func (j *reservation) Release(ctx context.Context, delay time.Duration) (bool, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if !j.live() {
		return false, nil
	}
	if delay < 0 {
		return false, ErrInvalidConfig
	}
	// Confirm a replacement before ACKing the original. This intentionally
	// prefers a duplicate over loss when the process dies between the two.
	op, cancel := context.WithDeadline(ctx, j.deadline)
	defer cancel()
	if err := j.driver.publish(op, j.name, j.delivery.Body, delay, j.attempts, j.delivery.MessageId); err != nil {
		j.finish()
		return false, err
	}
	if !j.live() {
		return false, nil
	}
	held, err := j.ack(op)
	if held {
		j.driver.metrics.released.Add(1)
	}
	return held, err
}

// A passive queue declaration supplies a response on the same channel
// after the frame containing this delivery's ACK.
func acknowledge(ctx context.Context, g *generation, ch *amqp.Channel, msg amqp.Delivery, physical string) error {
	if err := void(ctx, g, func() error { return msg.Ack(false) }); err != nil {
		return err
	}
	_, err := call(ctx, g, func() (amqp.Queue, error) { return ch.QueueInspect(physical) })
	return err
}
