package rabbitmq

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
)

func workloadMessage(id int) []byte {
	size := 1024
	if id%8 == 0 {
		size = 16 * 1024
	}
	p := bytes.Repeat([]byte{byte(id)}, size)
	binary.BigEndian.PutUint64(p, uint64(id))
	return p
}

// Called only by the gated disposable cluster fixture before broker failure.
func runQuorumWorkload(t *testing.T, uris []string) {
	const workers, batches, width = 4, 16, 32
	const total = workers * batches * width
	d, err := New(Config{URI: uris[0], FailoverURIs: uris[1:], Prefix: "cluster-workload",
		Queues: []string{"default"}, Prefetch: 32, MaxReservations: 64, BatchSize: width,
		OperationTimeout: 12 * time.Second, PollInterval: 20 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 65*time.Second)
	defer cancel()
	if err := d.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	got := make(chan int, total)
	timings := make(chan time.Duration, batches*workers)
	var once sync.Once
	var firstErr error
	launch := func(fn func() error) {
		wg.Go(func() {
			if err := fn(); err != nil {
				once.Do(func() { firstErr = err; cancel() })
			}
		})
	}
	started := time.Now()
	for w := range workers {
		launch(func() error {
			for batch := range batches {
				messages := make([][]byte, width)
				for i := range messages {
					messages[i] = workloadMessage((w*batches+batch)*width + i)
				}
				before := time.Now()
				if err := d.PushBulk(ctx, "default", messages); err != nil {
					return fmt.Errorf("confirmed publish: %w", err)
				}
				timings <- time.Since(before)
			}
			return nil
		})
		launch(func() error {
			for i := 0; i < total/workers; {
				if err := ctx.Err(); err != nil {
					return err
				}
				job, err := d.Reserve(ctx, []string{"default"})
				if err != nil {
					return fmt.Errorf("reserve: %w", err)
				}
				if job == nil {
					continue
				}
				p := job.Payload()
				if len(p) < 8 {
					return errors.New("truncated job")
				}
				id := binary.BigEndian.Uint64(p)
				if id >= total || !bytes.Equal(p, workloadMessage(int(id))) {
					return errors.New("unexpected job contents")
				}
				held, err := job.Delete(ctx)
				if err != nil || !held {
					return fmt.Errorf("ack held=%t err=%v", held, err)
				}
				got <- int(id)
				i++
			}
			return nil
		})
	}
	wg.Wait()
	elapsed := time.Since(started)
	if firstErr != nil {
		t.Fatal(firstErr)
	}
	close(got)
	close(timings)
	seen := [total]bool{}
	for id := range got {
		if seen[id] {
			t.Fatalf("duplicate synthetic ID %d", id)
		}
		seen[id] = true
	}
	if slices.Contains(seen[:], false) || d.Metrics().ActiveReservations != 0 || len(d.reservations) != 0 {
		t.Fatal("missing jobs or leaked reservations")
	}
	// A prefetched duplicate may be buffered beyond the expected count.
	// Close the stream before probing the same queue from a polling driver.
	d.stream.close()
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	probe, err := New(Config{URI: uris[0], Prefix: "cluster-workload", Queues: []string{"default"}, OperationTimeout: 12 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Close()
	for range 3 {
		tail, err := probe.Reserve(ctx, []string{"default"})
		if err != nil || tail != nil {
			t.Fatalf("unexpected trailing delivery: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	var latencies []time.Duration
	for elapsed := range timings {
		latencies = append(latencies, elapsed)
	}
	if len(latencies) != workers*batches {
		t.Fatal("missing publish confirmation")
	}
	slices.Sort(latencies)
	t.Logf("quorum workload: jobs=%d elapsed=%s jobs/s=%.1f batch_confirm_p95=%s", total, elapsed, total/elapsed.Seconds(), latencies[(len(latencies)*95+99)/100-1])
}
