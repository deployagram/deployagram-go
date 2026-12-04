package api

import (
	"encoding/json"
	"testing"
)

func TestLogOmitsAnEmptyTimestamp(t *testing.T) {
	data, err := json.Marshal(Log{Protocol: "HTTP", Source: "A", Target: "B", Message: "m", Body: "b"})
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(data, &fields); err != nil {
		t.Fatal(err)
	}
	if _, present := fields["timestamp"]; present {
		t.Fatalf("expected no timestamp key, got %s", data)
	}
}
