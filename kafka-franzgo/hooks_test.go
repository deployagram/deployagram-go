package franzgo

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	loggerclient "github.com/deployagram/deployagram-go/logger-client"
	"github.com/twmb/franz-go/pkg/kgo"
)

func collectorStub(t *testing.T) (*loggerclient.Client, *[]string) {
	t.Helper()
	var bodies []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		bodies = append(bodies, r.URL.Path+" "+string(data))
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	return loggerclient.New(server.URL), &bodies
}

func TestConsumedRecordIsReportedWhenPolled(t *testing.T) {
	client, bodies := collectorStub(t)
	hook := NewHook(client, "DontForget")

	hook.OnFetchRecordUnbuffered(&kgo.Record{Topic: "t", Partition: 2, Offset: 9}, true)

	want := `/kafka/consumer {"nameOfConsumingApp":"DontForget","protocol":"KAFKA Consumer","topic":"t","partition":2,"offset":9}`
	if len(*bodies) != 1 || (*bodies)[0] != want {
		t.Fatalf("got %v", *bodies)
	}
}

func TestRecordNotYetPolledIsNotReported(t *testing.T) {
	client, bodies := collectorStub(t)

	NewHook(client, "DontForget").OnFetchRecordUnbuffered(&kgo.Record{Topic: "t"}, false)

	if len(*bodies) != 0 {
		t.Fatalf("expected nothing reported, got %v", *bodies)
	}
}

func TestAcknowledgedRecordIsReportedAsProduced(t *testing.T) {
	client, bodies := collectorStub(t)

	NewHook(client, "BookOverflow").OnProduceRecordUnbuffered(&kgo.Record{Topic: "t", Partition: 0, Offset: 4}, nil)

	want := `/kafka/producer {"nameOfProducingApp":"BookOverflow","protocol":"KAFKA Producer","topic":"t","partition":0,"offset":4}`
	if len(*bodies) != 1 || (*bodies)[0] != want {
		t.Fatalf("got %v", *bodies)
	}
}

func TestFailedProduceIsNotReported(t *testing.T) {
	client, bodies := collectorStub(t)

	NewHook(client, "BookOverflow").OnProduceRecordUnbuffered(&kgo.Record{Topic: "t"}, io.EOF)

	if len(*bodies) != 0 {
		t.Fatalf("expected nothing reported, got %v", *bodies)
	}
}
