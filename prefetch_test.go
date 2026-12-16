package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func prefetchConfig(c *Config) {
	c.Queues = []string{"default"}
	c.Prefetch = 8
}

func TestPrefetchConfigValidation(t *testing.T) {
	for _, c := range []Config{
		{URI: "amqp://localhost/", Prefetch: -1},
		{URI: "amqp://localhost/", Prefetch: 257},
		{URI: "amqp://localhost/", Prefetch: 8, MaxReservations: 4},
		{URI: "amqp://localhost/", Prefetch: 8, Queues: []string{"default", "high"}},
	} {
		d, err := New(c)
		if !errors.Is(err, ErrInvalidConfig) {
			if d != nil {
				_ = d.Close()
			}
			t.Fatalf("invalid prefetch accepted: %v", err)
		}
	}
}

func TestPrefetchConcurrentDelivery(t *testing.T) {
	_, d := fixture(t, prefetchConfig)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	const workers, perWorker = 4, 16
	for i := 0; i < workers*perWorker; i++ {
		if err := d.Push(ctx, "default", []byte(fmt.Sprintf("job-%d", i)), 0); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	got := make(chan string, workers*perWorker)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWorker; {
				if err := ctx.Err(); err != nil {
					t.Error(err)
					return
				}
				j, err := d.Reserve(ctx, []string{"default"})
				if err != nil {
					t.Error(err)
					cancel()
					return
				}
				if j == nil {
					continue
				}
				payload := string(j.Payload())
				if held, err := j.Delete(ctx); err != nil || !held {
					t.Errorf("ack %s: %v %v", payload, held, err)
					cancel()
					return
				}
				got <- payload
				i++
			}
		}()
	}
	wg.Wait()
	close(got)
	seen := map[string]bool{}
	for payload := range got {
		if seen[payload] {
			t.Errorf("duplicate %s in failure-free run", payload)
		}
		seen[payload] = true
	}
	for i := 0; i < workers*perWorker; i++ {
		if !seen[fmt.Sprintf("job-%d", i)] {
			t.Errorf("missing %d", i)
		}
	}
	if d.Metrics().ActiveReservations != 0 {
		t.Fatal("reservation slots leaked")
	}
}

func TestPrefetchSharedAckAndExpiry(t *testing.T) {
	_, d := fixture(t, prefetchConfig)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, p := range []string{"a", "b", "c"} {
		if err := d.Push(ctx, "default", []byte(p), 0); err != nil {
			t.Fatal(err)
		}
	}
	a := reserveEventually(t, ctx, d, "default").(*reservation)
	b := reserveEventually(t, ctx, d, "default").(*reservation)
	c := reserveEventually(t, ctx, d, "default").(*reservation)
	if a.stream == nil || a.stream != b.stream || a.stream != c.stream {
		t.Fatal("stream not reused")
	}
	if held, err := a.Delete(ctx); err != nil || !held {
		t.Fatalf("ack: %v %v", held, err)
	}
	if held, err := b.Renew(ctx); err != nil || !held {
		t.Fatalf("peer invalidated on success: %v %v", held, err)
	}
	b.mu.Lock()
	b.deadline = time.Now().Add(80 * time.Millisecond)
	b.timer.Reset(80 * time.Millisecond)
	b.mu.Unlock()
	select {
	case <-c.done:
	case <-ctx.Done():
		t.Fatal("peer not invalidated after stream expiry")
	}
	seen := map[string]bool{}
	for i := 0; i < 2; i++ {
		j := reserveEventually(t, ctx, d, "default")
		seen[string(j.Payload())] = true
		if held, err := j.Delete(ctx); err != nil || !held {
			t.Fatalf("redelivery ack: %v %v", held, err)
		}
	}
	if seen["a"] || !seen["b"] || !seen["c"] {
		t.Fatalf("wrong redelivery: %v", seen)
	}
}

func BenchmarkConsumerDrain(b *testing.B) {
	for _, prefetch := range []int{0, 16} {
		b.Run(fmt.Sprintf("prefetch_%d", prefetch), func(b *testing.B) {
			_, d := fixture(b, func(c *Config) {
				c.Queues = []string{"default"}
				c.Prefetch = prefetch
			})
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				for j := 0; j < 32; j++ {
					if err := d.Push(ctx, "default", []byte("benchmark"), 0); err != nil {
						cancel()
						b.Fatal(err)
					}
				}
				b.StartTimer()
				for j := 0; j < 32; j++ {
					job := reserveEventually(b, ctx, d, "default")
					if held, err := job.Delete(ctx); err != nil || !held {
						cancel()
						b.Fatalf("ack: %v %v", held, err)
					}
				}
				cancel()
			}
		})
	}
}

func TestPrefetchSettlementWaitAndShutdown(t *testing.T) {
	_, d := fixture(t, prefetchConfig)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if err := d.PushBulk(ctx, "default", [][]byte{[]byte("one"), []byte("two")}); err != nil {
		t.Fatal(err)
	}
	a := reserveEventually(t, ctx, d, "default").(*reservation)
	b := reserveEventually(t, ctx, d, "default").(*reservation)
	stream := a.stream
	entered := make(chan struct{})
	release := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		result <- stream.settle(ctx, func() error {
			close(entered)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	short, stop := context.WithTimeout(ctx, 40*time.Millisecond)
	defer stop()
	if err := stream.settle(short, func() error { return errors.New("overlapping settlement") }); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("gate: %v", err)
	}
	closed := make(chan struct{})
	go func() { stream.close(); close(closed) }()
	select {
	case <-stream.done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	wait, cancelWait := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancelWait()
	if job, err := d.Reserve(wait, []string{"default"}); !errors.Is(err, context.DeadlineExceeded) || job != nil {
		t.Fatalf("replacement waited past deadline: %v", err)
	}
	if stream.ch.IsClosed() {
		t.Fatal("close raced active settlement")
	}
	close(release)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	select {
	case <-closed:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for _, job := range []*reservation{a, b} {
		if ok, err := job.Delete(ctx); err != nil || ok {
			t.Fatalf("lost reservation settled: %t %v", ok, err)
		}
	}
	for range 2 {
		job := reserveEventually(t, ctx, d, "default")
		if ok, err := job.Delete(ctx); err != nil || !ok {
			t.Fatal("requeue failed", err)
		}
	}
}
