package kafkasarama

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/IBM/sarama"
	"github.com/IBM/sarama/mocks"
	loggerclient "github.com/deployagram/deployagram-go/logger-client"
)

func collectorStub(t *testing.T) (*loggerclient.Client, *[]string) {
	t.Helper()
	var paths []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(data, &body)
		paths = append(paths, r.URL.Path)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	return loggerclient.New(server.URL), &paths
}

func TestProducerReportsTheAcknowledgedMessage(t *testing.T) {
	client, paths := collectorStub(t)
	cfg := sarama.NewConfig()
	cfg.Producer.Return.Successes = true
	inner := mocks.NewSyncProducer(t, cfg)
	inner.ExpectSendMessageAndSucceed()
	producer := NewProducer(inner, client, "BookOverflow")

	_, _, err := producer.SendMessage(&sarama.ProducerMessage{Topic: "t", Value: sarama.StringEncoder("x")})

	if err != nil || len(*paths) != 1 || (*paths)[0] != "/kafka/producer" {
		t.Fatalf("expected one producer report, got err=%v paths=%v", err, *paths)
	}
}
