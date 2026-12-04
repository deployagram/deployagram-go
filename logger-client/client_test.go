package loggerclient

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/deployagram/deployagram-go/api"
)

type recorded struct {
	method string
	path   string
	body   string
}

func collectorStub(t *testing.T, status int) (*Client, *[]recorded) {
	t.Helper()
	var calls []recorded
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		calls = append(calls, recorded{method: r.Method, path: r.URL.EscapedPath(), body: string(data)})
		w.WriteHeader(status)
	}))
	t.Cleanup(server.Close)
	return New(server.URL + "/"), &calls
}

func TestLogPostsTheEntryAsJSON(t *testing.T) {
	client, calls := collectorStub(t, http.StatusNoContent)

	err := client.Log(context.Background(), api.Log{Protocol: "HTTP", Source: "A", Target: "B", Message: "m", Body: "b"})

	if err != nil {
		t.Fatal(err)
	}
	call := (*calls)[0]
	if call.method != http.MethodPost || call.path != "/log" {
		t.Fatalf("got %s %s", call.method, call.path)
	}
	if call.body != `{"protocol":"HTTP","source":"A","target":"B","message":"m","body":"b"}` {
		t.Fatalf("got body %s", call.body)
	}
}

func TestMarkEndEscapesTheSequenceDiagramID(t *testing.T) {
	client, calls := collectorStub(t, http.StatusNoContent)

	if err := client.MarkEnd(context.Background(), "ReceiveEmailTest.accepts an email"); err != nil {
		t.Fatal(err)
	}

	if got := (*calls)[0].path; got != "/log/markEnd/ReceiveEmailTest.accepts%20an%20email" {
		t.Fatalf("got path %s", got)
	}
}

func TestFlushToCloudPostsBothIDs(t *testing.T) {
	client, calls := collectorStub(t, http.StatusOK)

	if err := client.FlushToCloud(context.Background(), "abc", "run-1"); err != nil {
		t.Fatal(err)
	}

	if got := (*calls)[0].path; got != "/run/markTestRunEnd/abc/run-1" {
		t.Fatalf("got path %s", got)
	}
}

func TestConfigureKafkaBrokerPutsTheBootstrapServers(t *testing.T) {
	client, calls := collectorStub(t, http.StatusNoContent)

	if err := client.ConfigureKafkaBroker(context.Background(), "localhost:9092"); err != nil {
		t.Fatal(err)
	}

	call := (*calls)[0]
	if call.method != http.MethodPut || call.path != "/kafka/configuration" || call.body != `{"bootstrapServers":"localhost:9092"}` {
		t.Fatalf("got %s %s %s", call.method, call.path, call.body)
	}
}

func TestKafkaConsumerReadPostsTheCoordinates(t *testing.T) {
	client, calls := collectorStub(t, http.StatusNoContent)

	err := client.KafkaConsumerRead(context.Background(), KafkaConsumerRead{
		NameOfConsumingApp: "DontForget", Protocol: "KAFKA Consumer", Topic: "t", Partition: 0, Offset: 7,
	})

	if err != nil {
		t.Fatal(err)
	}
	call := (*calls)[0]
	if call.path != "/kafka/consumer" || call.body != `{"nameOfConsumingApp":"DontForget","protocol":"KAFKA Consumer","topic":"t","partition":0,"offset":7}` {
		t.Fatalf("got %s %s", call.path, call.body)
	}
}

func TestKafkaProducerRecordPostsTheCoordinates(t *testing.T) {
	client, calls := collectorStub(t, http.StatusNoContent)

	err := client.KafkaProducerRecord(context.Background(), KafkaProducerRecord{
		NameOfProducingApp: "BookOverflow", Protocol: "KAFKA Producer", Topic: "t", Partition: 1, Offset: 3,
	})

	if err != nil {
		t.Fatal(err)
	}
	call := (*calls)[0]
	if call.path != "/kafka/producer" || call.body != `{"nameOfProducingApp":"BookOverflow","protocol":"KAFKA Producer","topic":"t","partition":1,"offset":3}` {
		t.Fatalf("got %s %s", call.path, call.body)
	}
}

func TestNonSuccessStatusIsReturned(t *testing.T) {
	client, _ := collectorStub(t, http.StatusConflict)

	err := client.ConfigureKafkaBroker(context.Background(), "x")

	collectorErr, ok := err.(*CollectorError)
	if !ok || collectorErr.Status != http.StatusConflict {
		t.Fatalf("expected a CollectorError with status 409, got %v", err)
	}
}
