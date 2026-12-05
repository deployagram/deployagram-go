//go:build integration

// These tests start their own Kafka broker with Testcontainers, so Docker must be running. Run them with:
//
//	go test -tags integration ./...
package kafkago

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	loggerclient "github.com/deployagram/deployagram-go/logger-client"
	"github.com/segmentio/kafka-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"
)

// startBroker starts a Kafka broker in a container and returns its bootstrap address.
func startBroker(t *testing.T) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	container, err := tckafka.Run(ctx, "confluentinc/confluent-local:7.5.0")
	if err != nil {
		t.Fatalf("start Kafka container: %v", err)
	}
	t.Cleanup(func() { _ = container.Terminate(context.Background()) })
	brokers, err := container.Brokers(ctx)
	if err != nil || len(brokers) == 0 {
		t.Fatalf("Kafka brokers: %v", err)
	}
	return brokers[0]
}

// recordedRequest is one request the collector received.
type recordedRequest struct {
	Path string
	Body map[string]any
}

// recordingCollector keeps each request, so a test can check what was recorded.
func recordingCollector(t *testing.T) (*loggerclient.Client, func() []recordedRequest) {
	t.Helper()
	var mu sync.Mutex
	var requests []recordedRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(data, &body)
		mu.Lock()
		requests = append(requests, recordedRequest{Path: r.URL.Path, Body: body})
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	return loggerclient.New(server.URL), func() []recordedRequest {
		mu.Lock()
		defer mu.Unlock()
		return append([]recordedRequest(nil), requests...)
	}
}

func TestWrittenAndReadMessagesAreReported(t *testing.T) {
	bootstrap := startBroker(t)
	topic := fmt.Sprintf("deployagram-go-kafkago-%d", time.Now().UnixNano())
	createTopic(t, bootstrap, topic)
	logger, requests := recordingCollector(t)

	writer := NewWriter(&kafka.Writer{
		Addr:         kafka.TCP(bootstrap),
		Topic:        topic,
		BatchTimeout: 10 * time.Millisecond,
	}, logger, "BookOverflow")
	t.Cleanup(func() { _ = writer.Close() })
	if err := writer.WriteMessages(context.Background(), kafka.Message{Value: []byte("a suggestion")}); err != nil {
		t.Fatalf("write: %v", err)
	}

	reader := NewReader(kafka.NewReader(kafka.ReaderConfig{
		Brokers:   []string{bootstrap},
		Topic:     topic,
		Partition: 0,
		MinBytes:  1,
		MaxBytes:  1_000_000,
		MaxWait:   500 * time.Millisecond,
	}), logger, "DontForget")
	t.Cleanup(func() { _ = reader.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := reader.ReadMessage(ctx); err != nil {
		t.Fatalf("read: %v", err)
	}

	got := requests()
	if !reported(got, "/kafka/producer", "nameOfProducingApp", "BookOverflow", topic) {
		t.Fatalf("no producer report for %s in %+v", topic, got)
	}
	if !reported(got, "/kafka/consumer", "nameOfConsumingApp", "DontForget", topic) {
		t.Fatalf("no consumer report for %s in %+v", topic, got)
	}
}

func createTopic(t *testing.T, bootstrap, topic string) {
	t.Helper()
	conn, err := kafka.DialContext(context.Background(), "tcp", bootstrap)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	controller, err := conn.Controller()
	if err != nil {
		t.Fatal(err)
	}
	controllerConn, err := kafka.DialContext(context.Background(), "tcp", fmt.Sprintf("%s:%d", controller.Host, controller.Port))
	if err != nil {
		t.Fatal(err)
	}
	defer controllerConn.Close()
	if err := controllerConn.CreateTopics(kafka.TopicConfig{Topic: topic, NumPartitions: 1, ReplicationFactor: 1}); err != nil && !strings.Contains(err.Error(), "already exists") {
		t.Fatal(err)
	}
}

// reported reports whether a request reached path with field set to value, for topic.
func reported(requests []recordedRequest, path, field, value, topic string) bool {
	for _, r := range requests {
		if r.Path == path && r.Body[field] == value && r.Body["topic"] == topic {
			return true
		}
	}
	return false
}
