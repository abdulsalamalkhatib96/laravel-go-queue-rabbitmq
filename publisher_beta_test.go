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

func TestConfirmClassification(t *testing.T) {
	result := BatchError{Uncertain: 3, Outcomes: []PublishOutcome{
		{Index: 0, MessageID: "a", Status: StatusUncertain},
		{Index: 1, MessageID: "b", Status: StatusUncertain},
		{Index: 2, MessageID: "c", Status: StatusUncertain},
	}}
	returns := make(chan amqp.Return, 3)
	confirms := make(chan amqp.Confirmation, 3)
	returns <- amqp.Return{MessageId: "b", ReplyCode: 312}
	confirms <- amqp.Confirmation{DeliveryTag: 4, Ack: true}
	confirms <- amqp.Confirmation{DeliveryTag: 5, Ack: true}
	confirms <- amqp.Confirmation{DeliveryTag: 6, Ack: false}
	err := collectConfirms(context.Background(), 4, returns, confirms, &result)
	if !errors.Is(err, ErrUnroutable) || !errors.Is(err, ErrPublishNack) || result.Confirmed != 1 || result.Rejected != 2 || result.Uncertain != 0 {
		t.Fatalf("classification: %+v %v", result, err)
	}
	if result.Outcomes[0].Status != StatusConfirmed || result.Outcomes[1].Status != StatusRejected || result.Outcomes[2].Status != StatusRejected {
		t.Fatalf("per-message outcomes: %+v", result.Outcomes)
	}
}

func TestConfirmInterrupted(t *testing.T) {
	result := BatchError{Uncertain: 2, Outcomes: []PublishOutcome{
		{Index: 0, MessageID: "a", Status: StatusUncertain},
		{Index: 1, MessageID: "b", Status: StatusUncertain},
	}}
	returns := make(chan amqp.Return, 2)
	confirms := make(chan amqp.Confirmation, 2)
	confirms <- amqp.Confirmation{DeliveryTag: 1, Ack: true}
	close(confirms)
	err := collectConfirms(context.Background(), 1, returns, confirms, &result)
	if !errors.Is(err, ErrPublishUncertain) || result.Confirmed != 1 || result.Uncertain != 1 || result.Outcomes[1].Status != StatusUncertain {
		t.Fatalf("interruption: %+v %v", result, err)
	}
}

func TestConfirmUnexpectedTag(t *testing.T) {
	result := BatchError{Uncertain: 1, Outcomes: []PublishOutcome{{MessageID: "a", Status: StatusUncertain}}}
	confirms := make(chan amqp.Confirmation, 1)
	confirms <- amqp.Confirmation{DeliveryTag: 3, Ack: true}
	err := collectConfirms(context.Background(), 1, nil, confirms, &result)
	if !errors.Is(err, ErrPublishUncertain) || result.Confirmed != 0 || result.Uncertain != 1 {
		t.Fatalf("unexpected tag: %+v %v", result, err)
	}
}

func TestBrokerMandatoryReturn(t *testing.T) {
	cfg, d := fixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	p, err := d.borrow(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer d.recycle(p, false)
	msg := publishMessage([]byte("not-routed"), 0, 0, "return-test", time.Now())
	result := BatchError{Uncertain: 1, Outcomes: []PublishOutcome{{MessageID: msg.MessageId, Status: StatusUncertain}}}
	err = void(ctx, p.g, func() error {
		first := p.ch.GetNextPublishSeqNo()
		// The fixture never creates this unique routing key.
		if err := p.ch.PublishWithContext(ctx, "", cfg.Prefix+".missing", true, false, msg); err != nil {
			return err
		}
		return collectConfirms(ctx, first, p.returns, p.confirms, &result)
	})
	if !errors.Is(err, ErrUnroutable) || result.Rejected != 1 || result.Confirmed != 0 {
		t.Fatalf("mandatory return: %+v %v", result, err)
	}
}
