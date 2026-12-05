package kafkaconfluent

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	loggerclient "github.com/deployagram/deployagram-go/logger-client"
)

// unreachableBroker is an address nothing listens on, so every delivery fails.
const unreachableBroker = "127.0.0.1:1"

// countingCollector counts the requests it receives, so a test can tell whether anything was reported.
func countingCollector(t *testing.T) (*loggerclient.Client, *int32) {
	t.Helper()
	var received int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&received, 1)
		_, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	return loggerclient.New(server.URL), &received
}

// givenProducerWithNoBroker returns a producer whose messages time out after half a second.
func givenProducerWithNoBroker(t *testing.T, logger *loggerclient.Client) *Producer {
	t.Helper()
	p, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers":  unreachableBroker,
		"message.timeout.ms": 500,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return NewProducer(p, logger, "BookOverflow")
}

// givenConsumerWithNoBroker returns a consumer subscribed to a topic on a broker that does not exist.
func givenConsumerWithNoBroker(t *testing.T, logger *loggerclient.Client) *Consumer {
	t.Helper()
	c, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers":  unreachableBroker,
		"group.id":           "deployagram-test",
		"auto.offset.reset":  "earliest",
		"session.timeout.ms": 6000,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if err := c.Subscribe("SuppliedSuggestionsTopic", nil); err != nil {
		t.Fatal(err)
	}
	return NewConsumer(c, logger, "DontForget")
}

func TestFailedDeliveryIsReturnedAndNotReported(t *testing.T) {
	logger, received := countingCollector(t)
	producer := givenProducerWithNoBroker(t, logger)
	topic := "SuppliedSuggestionsTopic"

	err := producer.ProduceSync(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &topic, Partition: kafka.PartitionAny},
		Value:          []byte("a suggestion"),
	})

	if err == nil {
		t.Fatal("a message the broker never acknowledged must fail")
	}
	if n := atomic.LoadInt32(received); n != 0 {
		t.Fatalf("nothing should be reported for a failed delivery, got %d requests", n)
	}
}

func TestMessageNotReadIsNotReported(t *testing.T) {
	logger, received := countingCollector(t)
	consumer := givenConsumerWithNoBroker(t, logger)

	msg, err := consumer.ReadMessage(200 * time.Millisecond)

	if err == nil || msg != nil {
		t.Fatalf("with no broker there is no message to read, got %v, %v", msg, err)
	}
	if n := atomic.LoadInt32(received); n != 0 {
		t.Fatalf("nothing should be reported when no message is read, got %d requests", n)
	}
}
