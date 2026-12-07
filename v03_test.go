package rabbitmq

import (
	"context"
	"errors"
	"testing"
)

func TestFailoverConfigAndOperationalControls(t *testing.T) {
	for _, cfg := range []Config{
		{URI: "amqp://localhost/", FailoverURIs: []string{"amqps://other/"}},
		{URI: "amqp://localhost/a", FailoverURIs: []string{"amqp://other/b"}},
		{URI: "amqp://localhost/", FailoverURIs: []string{"amqp://localhost/"}},
		{URI: "amqp://localhost/", AllowDeadLetterReplay: true},
	} {
		if _, err := New(cfg); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("invalid config accepted: %v", err)
		}
	}
	endpoints := []string{"amqp://other/"}
	d, err := New(Config{URI: "amqp://localhost/", FailoverURIs: endpoints})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	endpoints[0] = "changed"
	if d.cfg.FailoverURIs[0] != "amqp://other/" {
		t.Fatal("config aliases input")
	}
	d.PauseReservations()
	if _, err := d.Reserve(context.Background(), []string{"default"}); !errors.Is(err, ErrReservationsPaused) {
		t.Fatalf("paused reserve: %v", err)
	}
	d.ResumeReservations()
	if d.paused.Load() {
		t.Fatal("resume failed")
	}
	if _, err := d.ReplayDeadLetters(context.Background(), "default", 1, 0); !errors.Is(err, ErrReplayDisabled) {
		t.Fatalf("replay allowed: %v", err)
	}
}
