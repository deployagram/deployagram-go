package kafkago

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	loggerclient "github.com/deployagram/deployagram-go/logger-client"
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

func TestWriterReportsAcknowledgedMessagesWithNoBroker(t *testing.T) {
	// A write to an unreachable broker fails, so nothing is reported: the failure path.
	client, bodies := collectorStub(t)
	writer := NewWriter(newUnreachableWriter(), client, "BookOverflow")

	err := writer.WriteMessages(t.Context(), newMessage())

	if err == nil || len(*bodies) != 0 {
		t.Fatalf("expected a failed write and nothing reported, got err=%v reports=%v", err, *bodies)
	}
}
