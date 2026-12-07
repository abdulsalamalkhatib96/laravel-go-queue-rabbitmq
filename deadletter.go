package rabbitmq

import (
	"context"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.laravel.com/queue"
)

// Only opted-in reservations implement Failer: otherwise Laravel keeps
// recording permanent failures in its normal failed-jobs storage.
type deadReservation struct{ *reservation }

var _ queue.Failer = (*deadReservation)(nil)

func (j *deadReservation) Fail(ctx context.Context, _ error) (bool, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if !j.live() {
		return false, nil
	}
	physical, err := j.driver.cfg.physical(j.name)
	if err != nil {
		return false, err
	}
	op, cancel := context.WithDeadline(ctx, j.deadline)
	defer cancel()
	msg := publishMessage(j.delivery.Body, 0, j.attempts, j.delivery.MessageId, time.Now())
	msg.Headers["x-laravel-original-queue"] = j.name
	msg.Headers["x-laravel-failed-at"] = time.Now().UTC().Format(time.RFC3339Nano)
	// Error strings may contain credentials or customer data; deliberately
	// do not copy them into the broker. Laravel's logs remain the source.
	if _, err := j.driver.publishBatch(op, physical+".dead", []amqp.Publishing{msg}); err != nil {
		j.finish()
		return false, err
	}
	if !j.live() {
		return false, nil
	}
	held, err := j.ack(op)
	if held {
		j.driver.metrics.deadLettered.Add(1)
	}
	return held, err
}
