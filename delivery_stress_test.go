package rabbitmq

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestRejectContradictoryTLSVersions(t *testing.T) {
	for _, cfg := range []*tls.Config{
		{MaxVersion: tls.VersionTLS11},
		{MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS12},
	} {
		if d, err := New(Config{URI: "amqps://localhost/", TLSConfig: cfg}); !errors.Is(err, ErrInvalidConfig) {
			if d != nil {
				_ = d.Close()
			}
			t.Fatalf("contradictory TLS versions accepted: %v", err)
		}
	}
}

func TestConcurrentWorkerDelivery(t *testing.T) {
	_, d := fixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	const workers, perWorker = 4, 16
	const total = workers * perWorker
	for i := 0; i < total; i++ {
		if err := d.Push(ctx, "default", []byte(fmt.Sprintf("job-%d", i)), 0); err != nil {
			t.Fatal(err)
		}
	}
	delivered := make(chan string, total)
	var wg sync.WaitGroup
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
				if j.Attempts() != 1 {
					t.Errorf("unexpected attempt for %s: %d", payload, j.Attempts())
					cancel()
					return
				}
				if held, err := j.Delete(ctx); err != nil || !held {
					t.Errorf("ack %s: %v %v", payload, held, err)
					cancel()
					return
				}
				delivered <- payload
				i++
			}
		}()
	}
	wg.Wait()
	close(delivered)
	seen := make(map[string]bool, total)
	for payload := range delivered {
		if seen[payload] {
			t.Errorf("duplicate in failure-free run: %s", payload)
		}
		seen[payload] = true
	}
	for i := 0; i < total; i++ {
		if !seen[fmt.Sprintf("job-%d", i)] {
			t.Errorf("missing job %d", i)
		}
	}
}

// BenchmarkPublishReserveAck measures a serial end-to-end broker round trip,
// including publisher confirmation, polling/reservation and acknowledgement.
func BenchmarkPublishReserveAck(b *testing.B) {
	_, d := fixture(b)
	payload := []byte("benchmark-payload")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := d.Push(ctx, "default", payload, 0); err != nil {
			cancel()
			b.Fatal(err)
		}
		j := reserveEventually(b, ctx, d, "default")
		held, err := j.Delete(ctx)
		cancel()
		if err != nil || !held {
			b.Fatalf("ack: %v %v", held, err)
		}
	}
}
