package rabbitmq

import (
	"context"
	"errors"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.laravel.com/queue"
)

type betaJob struct {
	Mode string
}

func (betaJob) JobOptions() queue.Options {
	return queue.Options{Tries: 2, Backoff: []time.Duration{100 * time.Millisecond}}
}

func (j betaJob) Handle(ctx context.Context) error {
	switch j.Mode {
	case "retry":
		if queue.AttemptOf(ctx).Number() == 1 {
			return errors.New("retry test")
		}
	case "release":
		if queue.AttemptOf(ctx).Number() == 1 {
			return queue.Release(100 * time.Millisecond)
		}
	case "fail":
		return queue.Fail(errors.New("permanent test"))
	}
	return nil
}

func TestLaravelWorkerLifecycle(t *testing.T) {
	cfg, original := fixture(t)
	_ = original.Close()
	cfg.DeadLetter = true
	d, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	t.Cleanup(func() {
		conn, err := amqp.Dial(cfg.URI)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		ch, err := conn.Channel()
		if err != nil {
			t.Error(err)
			return
		}
		defer ch.Close()
		for _, name := range cfg.Queues {
			if _, err := ch.QueueDelete(cfg.Prefix+"."+name+".dead", false, false, false); err != nil {
				t.Error(err)
			}
		}
	})
	q, err := queue.New(queue.Config{
		Default: "rabbitmq",
		Connections: map[string]queue.Connection{
			"rabbitmq": {Driver: d, Queue: "default"},
		},
		Jobs: []any{betaJob{}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := d.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	w, err := q.Worker("rabbitmq")
	if err != nil {
		t.Fatal(err)
	}
	process := func(want queue.Outcome, attempts int) {
		t.Helper()
		var job queue.Reserved
		for ctx.Err() == nil && job == nil {
			job, err = w.Reserve(ctx, []string{"default"})
			if err != nil {
				t.Fatal(err)
			}
		}
		if job == nil || job.Attempts() != attempts {
			t.Fatalf("expected attempt %d, got %v", attempts, job)
		}
		got, err := w.Process(ctx, job)
		if err != nil || got.Outcome != want {
			t.Fatalf("worker: %+v %v", got, err)
		}
	}
	if _, err := q.Dispatch(ctx, betaJob{Mode: "retry"}); err != nil {
		t.Fatal(err)
	}
	process(queue.Retrying, 1)
	process(queue.Succeeded, 2)
	if _, err := q.Dispatch(ctx, betaJob{Mode: "release"}); err != nil {
		t.Fatal(err)
	}
	process(queue.Released, 1)
	process(queue.Succeeded, 2)
	if _, err := q.Dispatch(ctx, betaJob{Mode: "fail"}); err != nil {
		t.Fatal(err)
	}
	process(queue.Failed, 1)
	if m := d.Metrics(); m.Released != 2 || m.DeadLettered != 1 || m.ActiveReservations != 0 {
		t.Fatalf("worker metrics: %+v", m)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	if err := d.Push(ctx, "default", []byte("closed"), 0); !errors.Is(err, ErrClosed) {
		t.Fatalf("framework did not close driver: %v", err)
	}
}
