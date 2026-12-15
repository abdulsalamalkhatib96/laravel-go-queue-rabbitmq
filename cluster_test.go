package rabbitmq

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// Runs only against the disposable cluster created by scripts/test-cluster.sh.
// Never run against production; this intentionally kills the first broker.
func TestThreeNodeFailover(t *testing.T) {
	raw := os.Getenv("RABBITMQ_CLUSTER_TEST_URLS")
	if raw == "" {
		t.Skip("disposable cluster not configured")
	}
	uris := strings.Split(raw, ",")
	if len(uris) != 3 || os.Getenv("RABBITMQ_CLUSTER_TEST_DISPOSABLE") != "yes" {
		t.Fatal("expected disposable three-node test cluster")
	}
	if !t.Run("concurrent_quorum_delivery", func(t *testing.T) { runQuorumWorkload(t, uris) }) {
		return
	}
	d, err := New(Config{URI: uris[0], FailoverURIs: uris[1:], Prefix: "cluster-test", OperationTimeout: 12 * time.Second, PollInterval: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Second)
	defer cancel()
	if err := d.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	health, err := d.CheckHealth(ctx)
	if err != nil || health.PublisherEndpoint != 0 || health.ConsumerEndpoint != 0 {
		t.Fatalf("initial broker: %+v %v", health, err)
	}
	if err := d.PushBulk(ctx, "default", [][]byte{[]byte("held"), []byte("confirmed")}); err != nil {
		t.Fatal(err)
	}
	job := reserveEventually(t, ctx, d, "default")
	if string(job.Payload()) != "held" {
		t.Fatal("wrong initial job")
	}
	if out, err := exec.CommandContext(ctx, "docker", "kill", "odm-rabbit-1").CombinedOutput(); err != nil {
		t.Fatalf("kill test node: %v %s", err, out)
	}
	// Only retry health probes. Never retry a possibly published message.
	for {
		health, err = d.CheckHealth(ctx)
		if err == nil && health.PublisherEndpoint > 0 && health.ConsumerEndpoint > 0 {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("failover: %+v %v", health, err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	if held, err := job.Delete(ctx); err != nil || held {
		t.Fatalf("old reservation remained valid: %v %v", held, err)
	}
	seen := map[string]bool{}
	for len(seen) < 2 && ctx.Err() == nil {
		j, err := d.Reserve(ctx, []string{"default"})
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				t.Fatal(err)
			}
			time.Sleep(100 * time.Millisecond)
			continue
		}
		if j == nil {
			continue
		}
		seen[string(j.Payload())] = true
		if held, err := j.Delete(ctx); err != nil || !held {
			t.Fatalf("ack after failover: %v %v", held, err)
		}
	}
	if !seen["held"] || !seen["confirmed"] {
		t.Fatalf("confirmed jobs missing: %v", seen)
	}
	if err := d.Push(ctx, "default", []byte("new"), 0); err != nil {
		t.Fatal(err)
	}
	j := reserveEventually(t, ctx, d, "default")
	if string(j.Payload()) != "new" {
		t.Fatal("new job missing")
	}
	if held, err := j.Delete(ctx); err != nil || !held {
		t.Fatalf("new ack: %v %v", held, err)
	}
}
