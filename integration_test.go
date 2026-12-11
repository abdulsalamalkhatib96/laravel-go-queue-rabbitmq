package rabbitmq

import (
	"context"
	"fmt"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.laravel.com/queue"
	"os"
	"testing"
	"time"
)

func fixture(t testing.TB, configure ...func(*Config)) (Config, *Driver) {
	t.Helper()
	uri := os.Getenv("RABBITMQ_TEST_URL")
	if uri == "" {
		t.Skip("RABBITMQ_TEST_URL not set")
	}
	c := Config{URI: uri, Prefix: fmt.Sprintf("odm-test-%d", time.Now().UnixNano()), Queues: []string{"default", "high"}, PollInterval: 20 * time.Millisecond, AllowPartialClear: true}
	for _, change := range configure {
		change(&c)
	}
	d, err := New(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = d.Close()
		conn, err := amqp.Dial(uri)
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
		for _, n := range c.Queues {
			if _, err := ch.QueueDelete(c.Prefix+"."+n, false, false, false); err != nil {
				t.Error(err)
			}
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := d.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	return c, d
}
func reserveEventually(t testing.TB, ctx context.Context, d *Driver, names ...string) queue.Reserved {
	t.Helper()
	for ctx.Err() == nil {
		j, err := d.Reserve(ctx, names)
		if err != nil {
			t.Fatal(err)
		}
		if j != nil {
			return j
		}
	}
	t.Fatal("no reservation before deadline")
	return nil
}
func TestBrokerRoundTrip(t *testing.T) {
	c, d := fixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := d.Push(ctx, "default", []byte("low"), 0); err != nil {
		t.Fatal(err)
	}
	if err := d.Push(ctx, "high", []byte("high"), 0); err != nil {
		t.Fatal(err)
	}
	j := reserveEventually(t, ctx, d, "high", "default")
	if j.Queue() != "high" || j.Attempts() != 1 || string(j.Payload()) != "high" {
		t.Fatal("priority or payload mismatch")
	}
	if held, err := j.Renew(ctx); err != nil || !held {
		t.Fatalf("renew: %v %v", held, err)
	}
	if held, err := j.Release(ctx, time.Second); err != nil || !held {
		t.Fatalf("release: %v %v", held, err)
	}
	if next, err := d.Reserve(ctx, []string{"high"}); err != nil || next != nil {
		t.Fatalf("delayed became ready early: %v %v", next, err)
	}
	j = reserveEventually(t, ctx, d, "high")
	if j.Attempts() != 2 {
		t.Fatalf("attempts: %d", j.Attempts())
	}
	if held, err := j.Delete(ctx); err != nil || !held {
		t.Fatalf("ack: %v %v", held, err)
	}
	if held, err := j.Delete(ctx); err != nil || held {
		t.Fatal("stale ack accepted")
	}
	// Simulate a disconnected worker. RabbitMQ must return the unacked job.
	first := reserveEventually(t, ctx, d, "default")
	if first.Attempts() != 1 {
		t.Fatal("unexpected initial attempts")
	}
	_ = d.Close()
	other, err := New(c)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	again := reserveEventually(t, ctx, other, "default")
	if again.Attempts() < 2 || string(again.Payload()) != "low" {
		t.Fatalf("redelivery: %d", again.Attempts())
	}
	if held, err := again.Delete(ctx); err != nil || !held {
		t.Fatalf("redelivery ack: %v %v", held, err)
	}
}
func TestLeaseExpiry(t *testing.T) {
	_, d := fixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := d.Push(ctx, "default", []byte("lease"), 0); err != nil {
		t.Fatal(err)
	}
	j := reserveEventually(t, ctx, d, "default").(*reservation)
	// Shorten only the test reservation instead of waiting the framework's 60s.
	j.mu.Lock()
	j.deadline = time.Now().Add(100 * time.Millisecond)
	j.timer.Reset(100 * time.Millisecond)
	j.mu.Unlock()
	again := reserveEventually(t, ctx, d, "default")
	if again.Attempts() < 2 {
		t.Fatalf("attempts after expiry: %d", again.Attempts())
	}
	if held, err := j.Delete(ctx); err != nil || held {
		t.Fatal("expired reservation settled")
	}
	if held, err := again.Delete(ctx); err != nil || !held {
		t.Fatalf("ack: %v %v", held, err)
	}
}
