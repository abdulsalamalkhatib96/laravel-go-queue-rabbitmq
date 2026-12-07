package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.laravel.com/queue"
)

func TestV02Broker(t *testing.T) {
	cfg, original := fixture(t)
	_ = original.Close()
	cfg.DeadLetter = true
	cfg.BatchSize = 3
	d, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	t.Cleanup(func() {
		_ = d.Close()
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
	if err := d.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	payloads := make([][]byte, 8)
	for i := range payloads {
		payloads[i] = []byte(fmt.Sprintf("job-%d", i))
	}
	if err := d.PushBulk(ctx, "default", payloads); err != nil {
		t.Fatal(err)
	}
	metrics := d.Metrics()
	if metrics.Confirmed != 8 || metrics.ChannelsOpened != 1 || metrics.PoolHits != 2 {
		t.Fatalf("pool counters: %+v", metrics)
	}
	j := reserveEventually(t, ctx, d, "default")
	if string(j.Payload()) != "job-0" {
		t.Fatalf("batch order: %s", j.Payload())
	}
	f, ok := j.(queue.Failer)
	if !ok {
		t.Fatal("missing opt-in Failer")
	}
	if held, err := f.Fail(ctx, errors.New("do not leak this error")); err != nil || !held {
		t.Fatalf("dead letter: %v %v", held, err)
	}
	for i := 1; i < len(payloads); i++ {
		job := reserveEventually(t, ctx, d, "default")
		if string(job.Payload()) != string(payloads[i]) {
			t.Fatal("unexpected payload")
		}
		if held, err := job.Delete(ctx); err != nil || !held {
			t.Fatalf("delete: %v %v", held, err)
		}
	}
	if m := d.Metrics(); m.Confirmed != 9 || m.DeadLettered != 1 || m.Acked != 8 || m.ActiveReservations != 0 {
		t.Fatalf("metrics: %+v", m)
	}
	// Read the failure copy from a separate channel, preserving its opaque body.
	conn, err := amqp.Dial(cfg.URI)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	defer ch.Close()
	msg, ok, err := ch.Get(cfg.Prefix+".default.dead", false)
	if err != nil || !ok || string(msg.Body) != "job-0" || msg.Headers["x-laravel-original-queue"] != "default" || msg.Headers[attemptsHeader] != int64(1) {
		t.Fatalf("dead letter metadata: %+v %v %v", msg.Headers, ok, err)
	}
	if err := msg.Ack(false); err != nil {
		t.Fatal(err)
	}
	if endpoint := os.Getenv("RABBITMQ_TEST_MANAGEMENT_URL"); endpoint != "" {
		m, err := NewManagement(ManagementConfig{BaseURL: endpoint, AllowHTTP: true, Username: "test", Password: "test-only-password"})
		if err != nil {
			t.Fatal(err)
		}
		got, err := m.Queue(ctx, d, "default", true)
		if err != nil || got.Type != "quorum" {
			t.Fatalf("management: %+v %v", got, err)
		}
	}
}

func TestDefaultFailurePolicy(t *testing.T) {
	_, d := fixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := d.Push(ctx, "default", []byte("job"), 0); err != nil {
		t.Fatal(err)
	}
	j := reserveEventually(t, ctx, d, "default")
	if _, ok := j.(queue.Failer); ok {
		t.Fatal("default driver must preserve Laravel failed-job recording")
	}
	if held, err := j.Delete(ctx); err != nil || !held {
		t.Fatalf("delete: %v %v", held, err)
	}
}
