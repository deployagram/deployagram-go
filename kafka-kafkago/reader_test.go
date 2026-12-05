package kafkago

import (
	"context"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

func TestReaderReportsNothingWhenNoMessageIsRead(t *testing.T) {
	// With no broker there is no message, so the read fails and nothing is reported.
	client, bodies := collectorStub(t)
	reader := NewReader(kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"127.0.0.1:1"},
		Topic:   "SuppliedSuggestionsTopic",
		MaxWait: 50 * time.Millisecond,
	}), client, "DontForget")
	t.Cleanup(func() { _ = reader.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	msg, err := reader.ReadMessage(ctx)

	if err == nil {
		t.Fatalf("expected the read to fail, got %+v", msg)
	}
	if len(*bodies) != 0 {
		t.Fatalf("nothing should be reported when no message is read, got %v", *bodies)
	}
}
