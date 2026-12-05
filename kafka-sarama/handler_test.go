package kafkasarama

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/IBM/sarama"
	"github.com/IBM/sarama/mocks"
	loggerclient "github.com/deployagram/deployagram-go/logger-client"
)

// countingCollector counts the requests it receives, safely across goroutines.
func countingCollector(t *testing.T) (*loggerclient.Client, *int32) {
	t.Helper()
	var received int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&received, 1)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	return loggerclient.New(server.URL), &received
}

func TestFailedSendIsReturnedAndNotReported(t *testing.T) {
	logger, received := countingCollector(t)
	cfg := sarama.NewConfig()
	cfg.Producer.Return.Successes = true
	inner := mocks.NewSyncProducer(t, cfg)
	inner.ExpectSendMessageAndFail(sarama.ErrOutOfBrokers)
	producer := NewProducer(inner, logger, "BookOverflow")

	_, _, err := producer.SendMessage(&sarama.ProducerMessage{Topic: "SuppliedSuggestionsTopic", Value: sarama.StringEncoder("x")})

	if err == nil {
		t.Fatal("a send the broker refused must return its error")
	}
	if n := atomic.LoadInt32(received); n != 0 {
		t.Fatalf("nothing should be reported for a failed send, got %d requests", n)
	}
}

// claimOf is a consumer group claim that delivers the given messages and then closes.
type claimOf struct {
	messages chan *sarama.ConsumerMessage
}

func givenClaim(msgs ...*sarama.ConsumerMessage) *claimOf {
	ch := make(chan *sarama.ConsumerMessage, len(msgs))
	for _, m := range msgs {
		ch <- m
	}
	close(ch)
	return &claimOf{messages: ch}
}

func (c *claimOf) Topic() string                            { return "SuppliedSuggestionsTopic" }
func (c *claimOf) Partition() int32                         { return 0 }
func (c *claimOf) InitialOffset() int64                     { return 0 }
func (c *claimOf) HighWaterMarkOffset() int64               { return 0 }
func (c *claimOf) Messages() <-chan *sarama.ConsumerMessage { return c.messages }

// recordingHandler notes how many reports had arrived when it saw each message.
type recordingHandler struct {
	received *int32
	seen     []int32
}

func (h *recordingHandler) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (h *recordingHandler) Cleanup(sarama.ConsumerGroupSession) error { return nil }
func (h *recordingHandler) ConsumeClaim(_ sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for range claim.Messages() {
		h.seen = append(h.seen, atomic.LoadInt32(h.received))
	}
	return nil
}

func TestHandlerReportsEachMessageBeforeTheHandlerSeesIt(t *testing.T) {
	logger, received := countingCollector(t)
	inner := &recordingHandler{received: received}
	handler := NewHandler(inner, logger, "DontForget")
	claim := givenClaim(
		&sarama.ConsumerMessage{Topic: "SuppliedSuggestionsTopic", Partition: 0, Offset: 0, Value: []byte("one")},
		&sarama.ConsumerMessage{Topic: "SuppliedSuggestionsTopic", Partition: 0, Offset: 1, Value: []byte("two")},
	)

	if err := handler.ConsumeClaim(nil, claim); err != nil {
		t.Fatal(err)
	}

	if len(inner.seen) != 2 || inner.seen[0] != 1 || inner.seen[1] != 2 {
		t.Fatalf("each message must be reported before the handler sees it; reports seen at each message: %v", inner.seen)
	}
}
