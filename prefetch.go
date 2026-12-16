package rabbitmq

import (
	"context"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.laravel.com/queue"
)

// A single opt-in consumer stream shares a channel and broker QoS credit.
// Uncertain settlement or an expired lease closes the stream, requeuing
// unacked active and buffered deliveries. No handle may migrate generations.
type prefetchStream struct {
	g          *generation
	ch         *amqp.Channel
	deliveries <-chan amqp.Delivery
	done       chan struct{}
	shutdown   chan struct{}
	once       sync.Once
	retire     sync.Once
	settlement chan struct{}
	timeout    time.Duration
}

func (s *prefetchStream) alive() bool {
	select {
	case <-s.done:
		return false
	default:
		return s.g.alive() && !s.ch.IsClosed()
	}
}

// Invalidation wakes waiting callers immediately. Channel shutdown waits
// for any in-flight acknowledgement and its ordering RPC to finish.
func (s *prefetchStream) invalidate() { s.retire.Do(func() { close(s.done) }) }

func (s *prefetchStream) settle(ctx context.Context, fn func() error) error {
	if err := acquire(ctx, s.done, s.settlement); err != nil {
		return err
	}
	defer func() { <-s.settlement }()
	if err := ctx.Err(); err != nil {
		return err
	}
	if !s.alive() {
		return ErrBrokerUnavailable
	}
	err := fn()
	if err != nil {
		s.invalidate()
	}
	return err
}

func (s *prefetchStream) close() {
	s.invalidate()
	s.once.Do(func() {
		defer close(s.shutdown)
		s.settlement <- struct{}{}
		defer func() { <-s.settlement }()
		if s.g.alive() && !s.ch.IsClosed() {
			closeChannel(s.g, s.ch, s.timeout)
		}
	})
}

func (d *Driver) getPrefetch(ctx context.Context, name string) (*prefetchStream, error) {
	if err := acquire(ctx, d.done, d.prefetchGate); err != nil {
		return nil, err
	}
	defer func() { <-d.prefetchGate }()
	if d.stream != nil {
		if d.stream.alive() {
			return d.stream, nil
		}
		d.stream.invalidate()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-d.done:
			return nil, ErrClosed
		case <-d.stream.shutdown:
		}
		d.stream = nil
	}
	g, err := d.consumer.get(ctx)
	if err != nil {
		return nil, err
	}
	ch, err := openChannel(ctx, g)
	if err != nil {
		return nil, err
	}
	keep := false
	defer func() {
		if !keep {
			closeChannel(g, ch, d.cfg.OperationTimeout)
		}
	}()
	physical, err := d.cfg.physical(name)
	if err != nil {
		return nil, err
	}
	if err := declare(ctx, g, ch, physical); err != nil {
		return nil, err
	}
	if err := void(ctx, g, func() error { return ch.Qos(d.cfg.Prefetch, 0, false) }); err != nil {
		return nil, err
	}
	closed := ch.NotifyClose(make(chan *amqp.Error, 1))
	canceled := ch.NotifyCancel(make(chan string, 1))
	deliveries, err := call(ctx, g, func() (<-chan amqp.Delivery, error) {
		return ch.Consume(physical, "", false, false, false, false, nil)
	})
	if err != nil {
		return nil, err
	}
	s := &prefetchStream{shutdown: make(chan struct{}), settlement: make(chan struct{}, 1), g: g, ch: ch, deliveries: deliveries, done: make(chan struct{}), timeout: d.cfg.OperationTimeout}
	d.stream = s
	keep = true
	go func() {
		select {
		case <-g.done:
		case <-closed:
		case <-canceled:
		case <-s.done:
		}
		s.close()
	}()
	return s, nil
}

func (d *Driver) reservePrefetched(ctx context.Context, name string) (queue.Reserved, error) {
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
	s, err := d.getPrefetch(op, name)
	cancel()
	if err != nil {
		return nil, err
	}
	timer := time.NewTimer(d.cfg.PollInterval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-d.done:
		return nil, ErrClosed
	case <-s.done:
		return nil, ErrBrokerUnavailable
	case <-timer.C:
		return nil, nil
	case msg, ok := <-s.deliveries:
		if !ok || !s.alive() {
			s.invalidate()
			return nil, ErrBrokerUnavailable
		}
		if err := ctx.Err(); err != nil {
			// Delivery was pulled but not handed out. Requeue the stream.
			s.invalidate()
			return nil, err
		}
		attempts, err := deliveryAttempts(msg.Headers)
		if err != nil {
			s.invalidate()
			return nil, err
		}
		j := newReservation(d, s.g, s.ch, name, msg, attempts, s)
		owned = true
		if d.cfg.DeadLetter {
			return &deadReservation{reservation: j}, nil
		}
		return j, nil
	}
}
