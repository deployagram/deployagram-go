package kafkastack

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A fake docker that prints the pull message to stderr, as it does when the image is not cached, and the
// container ID to stdout.
const fakeDockerWithPull = `#!/bin/sh
echo "Unable to find image 'confluentinc/cp-kafka:7.6.1' locally" >&2
echo "7.6.1: Pulling from confluentinc/cp-kafka" >&2
echo "0123456789abcdef0123456789abcdef"
`

func TestRunTakesTheContainerIDFromStdoutOnly(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "docker"), []byte(fakeDockerWithPull), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	stack := &Stack{}

	id, err := stack.run(context.Background(), "deployagram-demo-kafka-test", "confluentinc/cp-kafka:7.6.1",
		"kafka-test", "localhost:19092:29092", nil)

	if err != nil {
		t.Fatal(err)
	}
	if id != "0123456789abcdef0123456789abcdef" {
		t.Fatalf("the container ID must be the stdout line, got %q", id)
	}
	if strings.Contains(id, "Unable") {
		t.Fatalf("pull messages must not reach the container ID: %q", id)
	}
}
