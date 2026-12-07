package rabbitmq

import (
	"context"
	"crypto/tls"
	"errors"
	amqp "github.com/rabbitmq/amqp091-go"
	"testing"
	"time"
)

func TestConfig(t *testing.T) {
	c := Config{URI: "amqp://guest:guest@localhost:5672/", Queues: []string{"default", "high"}}
	d, err := New(c)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	c.Queues[0] = "changed"
	if n, err := d.cfg.physical("default"); err != nil || n != "laravel.default" {
		t.Fatalf("name: %s %v", n, err)
	}
	if _, err := d.cfg.physical("unknown"); !errors.Is(err, ErrUnknownQueue) {
		t.Fatal(err)
	}
	if _, err := New(Config{URI: "amqps://localhost", TLSConfig: &tls.Config{InsecureSkipVerify: true}}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatal("insecure TLS accepted")
	}
	if _, err := New(Config{URI: "amqp://localhost", Queues: []string{"default", "default"}}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatal("duplicate queue accepted")
	}
	if _, err := d.Clear(context.Background(), "default"); !errors.Is(err, ErrPartialClear) {
		t.Fatal("unsafe purge accepted")
	}
}
func TestAttemptsAndScheduling(t *testing.T) {
	for _, tc := range []struct {
		h    amqp.Table
		want int
	}{{nil, 1}, {amqp.Table{attemptsHeader: int64(2), "x-delivery-count": int64(3)}, 6}, {amqp.Table{"x-delivery-count": int32(1)}, 2}, {amqp.Table{attemptsHeader: int64(2), "x-delivery-count": int64(1), "x-acquired-count": int64(3)}, 6}} {
		got, err := deliveryAttempts(tc.h)
		if err != nil || got != tc.want {
			t.Fatalf("attempts: %d %v", got, err)
		}
	}
	if _, err := deliveryAttempts(amqp.Table{attemptsHeader: int64(-1)}); err == nil {
		t.Fatal("negative count")
	}
	now := time.UnixMilli(1000)
	m := publishMessage([]byte("opaque"), time.Nanosecond, 2, "id", now)
	if m.Headers[deliveryTimeHeader] != int64(1002) || m.Headers[attemptsHeader] != int64(2) || m.DeliveryMode != amqp.Persistent {
		t.Fatalf("message: %+v", m)
	}
	if _, ok := publishMessage([]byte("x"), 0, 0, "id", now).Headers[deliveryTimeHeader]; ok {
		t.Fatal("immediate delivery scheduled")
	}
	if !supportedBroker(amqp.Table{"product": "RabbitMQ", "version": "4.4.1"}) || supportedBroker(amqp.Table{"product": "RabbitMQ", "version": "4.3.8"}) {
		t.Fatal("broker version gate")
	}
}
func TestClosedAndCanceled(t *testing.T) {
	d, err := New(Config{URI: "amqp://localhost"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := d.Push(ctx, "default", []byte("x"), 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled: %v", err)
	}
	_ = d.Close()
	_ = d.Close()
	if err := d.Push(context.Background(), "default", []byte("x"), 0); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed: %v", err)
	}
}
