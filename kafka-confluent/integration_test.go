//go:build integration

// These tests start their own Kafka broker with Testcontainers, so Docker must be running. Run them with:
//
//	go test -tags integration ./...
package kafkaconfluent

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	loggerclient "github.com/deployagram/deployagram-go/logger-client"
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

// report is one request the collector received.
type report struct {
	Path string
	Body map[string]any
}

// recordingCollector keeps each report, so a test can check what was recorded.
func recordingCollector(t *testing.T) (*loggerclient.Client, func() []report) {
	t.Helper()
	var mu sync.Mutex
	var reports []report
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(data, &body)
		mu.Lock()
		reports = append(reports, report{Path: r.URL.Path, Body: body})
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	return loggerclient.New(server.URL), func() []report {
		mu.Lock()
		defer mu.Unlock()
		return append([]report(nil), reports...)
	}
}

func TestProducedAndConsumedMessagesAreReported(t *testing.T) {
	bootstrap := startBroker(t)
	topic := fmt.Sprintf("deployagram-go-confluent-%d", time.Now().UnixNano())
	createTopic(t, bootstrap, topic)
	logger, reports := recordingCollector(t)

	raw, err := kafka.NewProducer(&kafka.ConfigMap{"bootstrap.servers": bootstrap})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(raw.Close)
	producer := NewProducer(raw, logger, "BookOverflow")
	name := topic
	if err := producer.ProduceSync(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &name, Partition: kafka.PartitionAny},
		Value:          []byte("a suggestion"),
	}); err != nil {
		t.Fatalf("produce: %v", err)
	}

	consumer := givenConsumerOn(t, bootstrap, logger, topic)
	msg := readOne(t, consumer)
	if msg == nil {
		t.Fatal("the consumer read no message")
	}

	got := reports()
	if !hasReport(got, "/kafka/producer", "nameOfProducingApp", "BookOverflow", topic) {
		t.Fatalf("no producer report for %s in %+v", topic, got)
	}
	if !hasReport(got, "/kafka/consumer", "nameOfConsumingApp", "DontForget", topic) {
		t.Fatalf("no consumer report for %s in %+v", topic, got)
	}
}

func createTopic(t *testing.T, bootstrap, topic string) {
	t.Helper()
	admin, err := kafka.NewAdminClient(&kafka.ConfigMap{"bootstrap.servers": bootstrap})
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	results, err := admin.CreateTopics(context.Background(), []kafka.TopicSpecification{{Topic: topic, NumPartitions: 1, ReplicationFactor: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || results[0].Error.Code() != kafka.ErrNoError {
		t.Fatalf("create topic %s: %+v", topic, results)
	}
}

func givenConsumerOn(t *testing.T, bootstrap string, logger *loggerclient.Client, topic string) *Consumer {
	t.Helper()
	raw, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers": bootstrap,
		"group.id":          "deployagram-go-test-" + topic,
		"auto.offset.reset": "earliest",
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	if err := raw.Subscribe(topic, nil); err != nil {
		t.Fatal(err)
	}
	return NewConsumer(raw, logger, "DontForget")
}

func readOne(t *testing.T, consumer *Consumer) *kafka.Message {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		msg, err := consumer.ReadMessage(time.Second)
		if err == nil {
			return msg
		}
	}
	return nil
}

// hasReport reports whether a request reached path with field set to value, for topic.
func hasReport(reports []report, path, field, value, topic string) bool {
	for _, r := range reports {
		if r.Path == path && r.Body[field] == value && r.Body["topic"] == topic {
			return true
		}
	}
	return false
}
