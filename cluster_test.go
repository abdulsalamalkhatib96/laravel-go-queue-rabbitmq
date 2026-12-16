package rabbitmq

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"regexp"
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
	id, owner := os.Getenv("RABBITMQ_CLUSTER_TEST_NODE"), os.Getenv("RABBITMQ_CLUSTER_TEST_OWNER")
	if !regexp.MustCompile("^[a-f0-9]{64}$").MatchString(id) || owner == "" {
		t.Fatal("missing disposable container identity")
	}
	label, e := exec.CommandContext(ctx, "docker", "inspect", "--format", `{{index .Config.Labels "laravel-go.test"}}`, id).Output()
	if e != nil || strings.TrimSpace(string(label)) != owner {
		t.Fatal("disposable container identity mismatch")
	}
	if out, err := exec.CommandContext(ctx, "docker", "kill", id).CombinedOutput(); err != nil {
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

// A failed Docker run must never remove a pre-existing container by name.
func TestClusterCleanupDoesNotOwnFailedRun(t *testing.T) {
	tmp := t.TempDir()
	script := `#!/usr/bin/env bash
echo "$*" >>"$TRACE"
case "$1 $2" in
"network create") echo synthetic-network ;;
"run -d") exit 125 ;;
"network rm") exit 0 ;;
*) exit 126 ;;
esac`
	if err := os.WriteFile(tmp+"/docker", []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", tmp+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("TRACE", tmp+"/calls")
	cmd := exec.CommandContext(t.Context(), "bash", "scripts/test-cluster.sh")
	if err := cmd.Run(); err == nil || cmd.ProcessState.ExitCode() != 125 {
		t.Fatalf("expected container conflict: %v", err)
	}
	log, err := os.ReadFile(tmp + "/calls")
	if err != nil || strings.Contains(string(log), "rm -f") || !strings.Contains(string(log), "network rm synthetic-network") {
		t.Fatal("unexpected cleanup")
	}
}
