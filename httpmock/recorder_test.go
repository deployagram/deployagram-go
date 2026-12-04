package httpmock

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	loggerclient "github.com/deployagram/deployagram-go/logger-client"
	jarcoal "github.com/jarcoal/httpmock"
)

type posted struct {
	Path string
	Body map[string]any
}

// collectorStub records each log the recorder posts.
func collectorStub(t *testing.T) (*loggerclient.Client, *[]posted) {
	t.Helper()
	var logs []posted
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(data, &body)
		logs = append(logs, posted{Path: r.URL.Path, Body: body})
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	return loggerclient.New(server.URL), &logs
}

func TestWrapRecordsTheRequestAndTheResponse(t *testing.T) {
	client, logs := collectorStub(t)
	recorder := NewRecorder(client, "BookOverflow")
	answer := func(req *http.Request) (*http.Response, error) {
		return jarcoal.NewStringResponse(http.StatusOK, `{"name":"Refactoring"}`), nil
	}
	wrapped := recorder.Wrap(Callee{Name: "ClassicBooks", Endpoint: "ClassicBooks/random"}, answer)

	req, _ := http.NewRequest(http.MethodGet, "http://classicbooks/ClassicBooks/random", nil)
	resp, err := wrapped(req)

	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	if string(body) != `{"name":"Refactoring"}` {
		t.Fatalf("the stub's answer must reach the caller, got %s", body)
	}
	if len(*logs) != 2 {
		t.Fatalf("expected a request and a response, got %d logs", len(*logs))
	}
	request := (*logs)[0].Body
	if request["source"] != "BookOverflow" || request["target"] != "ClassicBooks" ||
		request["message"] != "GET Request from BookOverflow to ClassicBooks" {
		t.Fatalf("unexpected request log %v", request)
	}
	response := (*logs)[1].Body
	if response["source"] != "ClassicBooks" || response["message"] != "GET Response from ClassicBooks to BookOverflow" {
		t.Fatalf("unexpected response log %v", response)
	}
	if !strings.Contains(request["body"].(string), `"Endpoint":"ClassicBooks/random"`) {
		t.Fatalf("the request body should name the endpoint, got %v", request["body"])
	}
	if !strings.Contains(response["body"].(string), `"ResponseCode":200`) {
		t.Fatalf("the response body should carry the status, got %v", response["body"])
	}
}
