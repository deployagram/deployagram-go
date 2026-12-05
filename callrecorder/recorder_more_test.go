package callrecorder

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestDoSendsThePostBodyAndRecordsIt(t *testing.T) {
	var received string
	answer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		received = string(data)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer answer.Close()
	client, logs := collectorStub(t)
	req, _ := http.NewRequest(http.MethodPost, answer.URL+"/Emailer/email", strings.NewReader(`{"to":"reader@example.test"}`))

	resp, err := New(client, "DontForget", "Emailer").Do(http.DefaultClient, req)

	if err != nil || resp.StatusCode != http.StatusAccepted {
		t.Fatalf("the call must still be sent, got %v %v", resp, err)
	}
	if received != `{"to":"reader@example.test"}` {
		t.Fatalf("the server must receive the body after it was recorded, got %q", received)
	}
	if len(*logs) != 2 {
		t.Fatalf("expected a request and a response, got %+v", *logs)
	}
	var request struct{ Body string }
	if err := json.Unmarshal([]byte((*logs)[0].Body), &request); err != nil || request.Body != `{"to":"reader@example.test"}` {
		t.Fatalf("the request body must be recorded, got %s (%v)", (*logs)[0].Body, err)
	}
}

func TestNilBodyIsRecordedAsJSONNull(t *testing.T) {
	client, logs := collectorStub(t)
	recorder := New(client, "BookOverflow", "ClassicBooks")

	recorder.RecordRequest(http.MethodGet, "/ClassicBooks/random", http.Header{}, nil)

	if len(*logs) != 1 || !strings.Contains((*logs)[0].Body, `"Body":null`) {
		t.Fatalf("a request without a body must record JSON null, got %+v", *logs)
	}
	if !strings.Contains((*logs)[0].Body, `"Endpoint":"ClassicBooks/random"`) {
		t.Fatalf("the leading slash must be dropped from the endpoint, got %s", (*logs)[0].Body)
	}
}

func TestFailedCallReturnsItsErrorAndRecordsOnlyTheRequest(t *testing.T) {
	// Port 1 on localhost refuses connections, so the call fails before any response arrives.
	client, logs := collectorStub(t)
	req, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1:1/ClassicBooks/random", nil)

	resp, err := New(client, "BookOverflow", "ClassicBooks").Do(http.DefaultClient, req)

	if err == nil {
		_ = resp.Body.Close()
		t.Fatal("a refused connection must be returned as an error")
	}
	if len(*logs) != 1 || (*logs)[0].Message != "GET Request from BookOverflow to ClassicBooks" {
		t.Fatalf("only the request must be recorded when no response arrives, got %+v", *logs)
	}
}
