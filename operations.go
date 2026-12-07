package rabbitmq

import (
	"context"
	"errors"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

var (
	ErrBrokerUnavailable  = errors.New("rabbitmq: no broker endpoint available")
	ErrReservationsPaused = errors.New("rabbitmq: local reservations paused")
	ErrReplayDisabled     = errors.New("rabbitmq: dead-letter replay disabled")
)

// PauseReservations stops new reservations on this driver instance only.
// Calls already in flight and held jobs may finish. Publishing is unaffected.
// Do not use as a distributed pause or as proof that a queue can be purged.
func (d *Driver) PauseReservations()  { d.paused.Store(true) }
func (d *Driver) ResumeReservations() { d.paused.Store(false) }

// Health reports the two independent AMQP lanes. Endpoint indices refer to
// Config.URI (0) and FailoverURIs (1 onward); no credentials are returned.
// This performs a channel-open/close round trip, not a quorum write probe.
type Health struct {
	PublisherOK       bool
	ConsumerOK        bool
	PublisherEndpoint int
	ConsumerEndpoint  int
	Paused            bool
	CheckedAt         time.Time
}

func (d *Driver) CheckHealth(ctx context.Context) (Health, error) {
	h := Health{PublisherEndpoint: -1, ConsumerEndpoint: -1, Paused: d.paused.Load(), CheckedAt: time.Now().UTC()}
	probe := func(l *lane) (int, error) {
		op, cancel := d.timeout(ctx)
		defer cancel()
		g, err := l.get(op)
		if err != nil {
			return -1, err
		}
		ch, err := openChannel(op, g)
		if err != nil {
			return -1, err
		}
		if err := void(op, g, ch.Close); err != nil {
			return -1, err
		}
		return g.endpoint, nil
	}
	var pubErr, conErr error
	h.PublisherEndpoint, pubErr = probe(d.publisher)
	h.ConsumerEndpoint, conErr = probe(d.consumer)
	h.PublisherOK = pubErr == nil
	h.ConsumerOK = conErr == nil
	return h, errors.Join(pubErr, conErr)
}

// ReplayResult distinguishes positive replacement confirms from successful
// removal of the original DLQ messages. A confirmed but unacknowledged copy
// can result in duplicates, and an uncertain publish must not be retried blindly.
type ReplayResult struct {
	Confirmed int
	Removed   int
	Uncertain int
}

// ReplayDeadLetters moves up to limit failed messages back to their own logical
// queue. Requires explicit configuration, resets the driver's attempt offset,
// retains the original message ID and body, and stops at the first error.
// Laravel's payload ID, job state and original dispatch timestamp are unchanged.
// Replaying chains, batches or expired jobs needs application-level review.
func (d *Driver) ReplayDeadLetters(ctx context.Context, name string, limit int, delay time.Duration) (ReplayResult, error) {
	var result ReplayResult
	if !d.cfg.DeadLetter || !d.cfg.AllowDeadLetterReplay {
		return result, ErrReplayDisabled
	}
	physical, err := d.cfg.physical(name)
	if err != nil {
		return result, err
	}
	if limit < 1 || limit > 1000 || delay < 0 {
		return result, ErrInvalidConfig
	}
	for i := 0; i < limit; i++ {
		found, err := d.replayOne(ctx, name, physical, delay, &result)
		if err != nil || !found {
			return result, err
		}
	}
	return result, nil
}

func (d *Driver) replayOne(ctx context.Context, name, physical string, delay time.Duration, result *ReplayResult) (bool, error) {
	op, cancel := d.timeout(ctx)
	defer cancel()
	if err := acquire(op, d.done, d.reservations); err != nil {
		return false, err
	}
	defer func() { <-d.reservations }()
	g, err := d.consumer.get(op)
	if err != nil {
		return false, err
	}
	ch, err := openChannel(op, g)
	if err != nil {
		return false, err
	}
	defer closeChannel(g, ch, d.cfg.OperationTimeout)
	if err := declare(op, g, ch, physical+".dead"); err != nil {
		return false, err
	}
	var found bool
	var msg amqp.Delivery
	err = void(op, g, func() error {
		var err error
		msg, found, err = ch.Get(physical+".dead", false)
		return err
	})
	if err != nil || !found {
		return found, err
	}
	original, ok := msg.Headers["x-laravel-original-queue"].(string)
	if !ok || original != name || msg.MessageId == "" {
		return true, ErrInvalidConfig
	}
	if err := d.publish(op, name, msg.Body, delay, 0, msg.MessageId); err != nil {
		if errors.Is(err, ErrPublishUncertain) {
			result.Uncertain++
		}
		return true, err
	}
	result.Confirmed++
	if err := void(op, g, func() error { return msg.Ack(false) }); err != nil {
		return true, err
	}
	if err := void(op, g, ch.Close); err != nil {
		return true, err
	}
	result.Removed++
	return true, nil
}
