package rabbitmq

import (
	"context"
	"errors"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestBatchOutcomeAccounting(t *testing.T) {
	d, err := New(Config{URI: "amqp://localhost"})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = d.PushBulk(ctx, "default", [][]byte{[]byte("first"), []byte("second")})
	var batch *BatchError
	if !errors.As(err, &batch) || len(batch.Outcomes) != 2 || batch.Unsent != 2 {
		t.Fatalf("batch: %+v", err)
	}
	for i, outcome := range batch.Outcomes {
		if outcome.Index != i || outcome.Status != StatusUnsent {
			t.Fatalf("outcome: %+v", outcome)
		}
	}
}

func TestPublisherUncertainAndRecovery(t *testing.T) {
	_, d := fixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := d.Push(ctx, "default", []byte("first"), 0); err != nil {
		t.Fatal(err)
	}
	d.publisher.mu.Lock()
	old := d.publisher.current
	d.publisher.mu.Unlock()
	old.abort()
	if err := d.Push(ctx, "default", []byte("second"), 0); err != nil {
		t.Fatal(err)
	}
	if d.Metrics().ChannelsOpened != 2 {
		t.Fatal("stale channel reused")
	}
	for i := 0; i < 2; i++ {
		job := reserveEventually(t, ctx, d, "default")
		if held, err := job.Delete(ctx); err != nil || !held {
			t.Fatalf("settle: %v %v", held, err)
		}
	}
	// Duplicate or empty IDs must be rejected before the first publish.
	physical, _ := d.cfg.physical("default")
	msg := publishMessage([]byte("invalid"), 0, 0, "duplicate", time.Now())
	result, err := d.publishBatch(ctx, physical, []amqp.Publishing{msg, msg})
	if !errors.Is(err, ErrInvalidConfig) || result.Unsent != 2 || result.Uncertain != 0 {
		t.Fatalf("duplicate batch: %+v %v", result, err)
	}
}
