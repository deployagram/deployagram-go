//go:build integration

package kafkastack

import (
	"context"
	"net"
	"net/http"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// These tests start a real broker and registry with the Docker CLI, so Docker must be running. They start
// and stop their own containers; nothing needs to be running beforehand.
func TestStackStartsAndStopsItsContainers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	stack, err := Start(ctx)
	if err != nil {
		t.Fatalf("start the stack: %v", err)
	}

	conn, err := net.DialTimeout("tcp", stack.Bootstrap, 5*time.Second)
	if err != nil {
		stack.Stop()
		t.Fatalf("the broker must accept connections at %s: %v", stack.Bootstrap, err)
	}
	_ = conn.Close()

	resp, err := http.Get(stack.RegistryURL + "/subjects")
	if err != nil {
		stack.Stop()
		t.Fatalf("the registry must answer at %s: %v", stack.RegistryURL, err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		stack.Stop()
		t.Fatalf("the registry answered %d", resp.StatusCode)
	}

	stack.Stop()
	// The container is named deployagram-demo-kafka-<suffix>; the network alias is kafka-<suffix>.
	name := "deployagram-demo-kafka-" + strings.TrimPrefix(stack.kafkaAlias, "kafka-")
	out, err := exec.Command("docker", "ps", "-a", "--filter", "name="+name, "--format", "{{.Names}}").CombinedOutput()
	if err != nil {
		t.Fatalf("docker ps: %v %s", err, out)
	}
	if strings.TrimSpace(string(out)) != "" {
		t.Fatalf("the broker container must be removed after Stop, still found %q", out)
	}
}
