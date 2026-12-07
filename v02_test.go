package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestV02Config(t *testing.T) {
	for _, cfg := range []Config{
		{URI: "amqp://localhost", BatchSize: 257},
		{URI: "amqp://localhost", Queues: []string{"default", "default.dead"}, DeadLetter: true},
	} {
		if _, err := New(cfg); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("invalid config: %v", err)
		}
	}
	d, err := New(Config{URI: "amqp://localhost", BatchSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = d.PushBulk(ctx, "default", [][]byte{[]byte("a"), []byte("b"), []byte("c")})
	var partial *BatchError
	if !errors.As(err, &partial) || partial.Unsent != 3 || partial.Confirmed != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("batch cancel: %+v", err)
	}
}

func TestManagementMetrics(t *testing.T) {
	d, err := New(Config{URI: "amqp://localhost", DeadLetter: true})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.EscapedPath() != "/api/queues/%2F/laravel.default.dead" {
			t.Errorf("unexpected path: %s", r.URL.EscapedPath())
		}
		user, pass, ok := r.BasicAuth()
		if !ok || user != "monitor" || pass != "test" {
			t.Error("missing management authentication")
		}
		fmt.Fprint(w, `{"name":"laravel.default.dead","vhost":"/","type":"quorum","messages":2,"messages_ready":0,"messages_unacknowledged":2}`)
	}))
	defer srv.Close()
	if _, err := NewManagement(ManagementConfig{BaseURL: srv.URL}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatal("plaintext not explicitly allowed")
	}
	m, err := NewManagement(ManagementConfig{BaseURL: srv.URL, AllowHTTP: true, Username: "monitor", Password: "test"})
	if err != nil {
		t.Fatal(err)
	}
	got, err := m.Queue(context.Background(), d, "default", true)
	if err != nil || got.Ready == nil || *got.Ready != 0 || got.Delayed != nil || got.Unacknowledged == nil || *got.Unacknowledged != 2 {
		t.Fatalf("metrics: %+v %v", got, err)
	}
}

func TestManagementRejectsRedirect(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("redirect followed")
	}))
	defer target.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer srv.Close()
	m, err := NewManagement(ManagementConfig{BaseURL: srv.URL, AllowHTTP: true})
	if err != nil {
		t.Fatal(err)
	}
	d, err := New(Config{URI: "amqp://localhost"})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if _, err := m.Queue(context.Background(), d, "default", false); !errors.Is(err, ErrManagement) || !strings.Contains(err.Error(), "307") {
		t.Fatalf("redirect: %v", err)
	}
}
