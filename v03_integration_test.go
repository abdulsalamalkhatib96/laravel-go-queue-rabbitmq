package rabbitmq

import (
	"context"
	"errors"
	"io"
	"net"
	"net/url"
	"os"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.laravel.com/queue"
)

func TestSilentEndpointFailover(t *testing.T) {
	cfg, original := fixture(t)
	_ = original.Close()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	done := make(chan struct{})
	defer close(done)
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				select {
				case <-done:
				case <-time.After(10 * time.Second):
				}
			}()
		}
	}()
	primary, err := url.Parse(cfg.URI)
	if err != nil {
		t.Fatal(err)
	}
	primary.Host = listener.Addr().String()
	cfg.FailoverURIs = []string{cfg.URI}
	cfg.URI = primary.String()
	cfg.OperationTimeout = 4 * time.Second
	d, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	health, err := d.CheckHealth(ctx)
	if err != nil || !health.PublisherOK || !health.ConsumerOK || health.PublisherEndpoint != 1 || health.ConsumerEndpoint != 1 {
		t.Fatalf("silent failover: %+v %v", health, err)
	}
	if err := d.Push(ctx, "default", []byte("reconnect"), 0); err != nil {
		t.Fatal(err)
	}
	job := reserveEventually(t, ctx, d, "default")
	old := job.(*reservation)
	old.g.abort()
	deadline := time.Now().Add(3 * time.Second)
	for d.Metrics().ActiveReservations != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if d.Metrics().ActiveReservations != 0 {
		t.Fatal("disconnected reservation leaked")
	}
	if held, err := job.Delete(ctx); err != nil || held {
		t.Fatalf("stale settlement: %v %v", held, err)
	}
	again := reserveEventually(t, ctx, d, "default")
	if again.Attempts() < 2 || string(again.Payload()) != "reconnect" {
		t.Fatalf("redelivery: %v", again.Attempts())
	}
	if held, err := again.Delete(ctx); err != nil || !held {
		t.Fatalf("ack: %v %v", held, err)
	}
}

func TestDeadLetterReplay(t *testing.T) {
	cfg, original := fixture(t)
	_ = original.Close()
	cfg.DeadLetter = true
	cfg.AllowDeadLetterReplay = true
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
		for _, n := range cfg.Queues {
			if _, err := ch.QueueDelete(cfg.Prefix+"."+n+".dead", false, false, false); err != nil {
				t.Error(err)
			}
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	if err := d.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	if err := d.Push(ctx, "default", []byte("replay"), 0); err != nil {
		t.Fatal(err)
	}
	job := reserveEventually(t, ctx, d, "default")
	if held, err := job.(queue.Failer).Fail(ctx, errors.New("test")); err != nil || !held {
		t.Fatalf("fail: %v %v", held, err)
	}
	result, err := d.ReplayDeadLetters(ctx, "default", 2, 0)
	if err != nil || result.Confirmed != 1 || result.Removed != 1 || result.Uncertain != 0 {
		t.Fatalf("replay: %+v %v", result, err)
	}
	job = reserveEventually(t, ctx, d, "default")
	if job.Attempts() != 1 || string(job.Payload()) != "replay" {
		t.Fatal("replay did not reset attempt offset or preserve body")
	}
	if held, err := job.Delete(ctx); err != nil || !held {
		t.Fatalf("delete: %v %v", held, err)
	}
}

func BenchmarkPublishBatch(b *testing.B) {
	uri := os.Getenv("RABBITMQ_TEST_URL")
	if uri == "" {
		b.Skip("RABBITMQ_TEST_URL not set")
	}
	for _, size := range []int{1, 64} {
		b.Run(map[int]string{1: "single", 64: "batch"}[size], func(b *testing.B) {
			cfg := Config{URI: uri, Prefix: "bench-" + time.Now().Format("150405.000000000"), BatchSize: size}
			d, err := New(cfg)
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() {
				_ = d.Close()
				conn, err := amqp.Dial(uri)
				if err != nil {
					b.Error(err)
					return
				}
				defer conn.Close()
				ch, err := conn.Channel()
				if err != nil {
					b.Error(err)
					return
				}
				defer ch.Close()
				_, _ = ch.QueueDelete(cfg.Prefix+".default", false, false, false)
			})
			payloads := make([][]byte, 64)
			for i := range payloads {
				payloads[i] = []byte("opaque test payload")
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := d.PushBulk(context.Background(), "default", payloads); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// dropWriter simulates a silent network partition without closing either TCP
// socket. It is used only by this disposable integration test.
type dropWriter struct {
	conn net.Conn
	drop *atomic.Bool
}

func (w dropWriter) Write(p []byte) (int, error) {
	if w.drop.Load() {
		return len(p), nil
	}
	return w.conn.Write(p)
}

func TestEstablishedConnectionPartition(t *testing.T) {
	cfg, original := fixture(t)
	_ = original.Close()
	uri, err := url.Parse(cfg.URI)
	if err != nil {
		t.Fatal(err)
	}
	upstream := uri.Host
	if uri.Port() == "" {
		upstream = net.JoinHostPort(uri.Hostname(), "5672")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	var drop atomic.Bool
	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer client.Close()
				server, err := net.DialTimeout("tcp", upstream, 2*time.Second)
				if err != nil {
					return
				}
				defer server.Close()
				done := make(chan struct{})
				go func() {
					defer close(done)
					_, _ = io.Copy(dropWriter{client, &drop}, server)
					_ = client.Close()
				}()
				_, _ = io.Copy(dropWriter{server, &drop}, client)
				_ = server.Close()
				<-done
			}()
		}
	}()
	cfg.FailoverURIs = []string{cfg.URI}
	uri.Host = listener.Addr().String()
	cfg.URI = uri.String()
	cfg.OperationTimeout = 3 * time.Second
	d, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	h, err := d.CheckHealth(ctx)
	if err != nil || h.PublisherEndpoint != 0 || h.ConsumerEndpoint != 0 {
		t.Fatalf("initial proxy: %+v %v", h, err)
	}
	drop.Store(true)
	if _, err := d.CheckHealth(ctx); err == nil {
		t.Fatal("blackholed connection reported healthy")
	}
	h, err = d.CheckHealth(ctx)
	if err != nil || h.PublisherEndpoint != 1 || h.ConsumerEndpoint != 1 {
		t.Fatalf("partition failover: %+v %v", h, err)
	}
	if err := d.Push(ctx, "default", []byte("after-partition"), 0); err != nil {
		t.Fatal(err)
	}
	job := reserveEventually(t, ctx, d, "default")
	if string(job.Payload()) != "after-partition" {
		t.Fatal("wrong payload")
	}
	if held, err := job.Delete(ctx); err != nil || !held {
		t.Fatalf("delete: %v %v", held, err)
	}
}

func TestAcquisitionCountAfterNack(t *testing.T) {
	_, d := fixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := d.Push(ctx, "default", []byte("nack"), 0); err != nil {
		t.Fatal(err)
	}
	j := reserveEventually(t, ctx, d, "default").(*reservation)
	j.mu.Lock()
	err := void(ctx, j.g, func() error { return j.delivery.Nack(false, true) })
	j.finish()
	j.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	again := reserveEventually(t, ctx, d, "default")
	if again.Attempts() != 2 {
		t.Fatalf("acquisition count: %d", again.Attempts())
	}
	if held, err := again.Delete(ctx); err != nil || !held {
		t.Fatalf("delete: %v %v", held, err)
	}
}
