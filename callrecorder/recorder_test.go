package callrecorder

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/deployagram/deployagram-go/api"
	loggerclient "github.com/deployagram/deployagram-go/logger-client"
)

func collectorStub(t *testing.T) (*loggerclient.Client, *[]api.Log) {
	t.Helper()
	var logs []api.Log
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		var entry api.Log
		_ = json.Unmarshal(data, &entry)
		logs = append(logs, entry)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	return loggerclient.New(server.URL), &logs
}

func TestDoRecordsTheRequestAndTheResponse(t *testing.T) {
	answer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"name":"Refactoring"}`))
	}))
	defer answer.Close()
	client, logs := collectorStub(t)
	req, _ := http.NewRequest(http.MethodGet, answer.URL+"/BookOverflow/suggestion?email=a%40b.c", nil)

	resp, err := New(client, "ORG_x:AliceA", "BookOverflow").Do(http.DefaultClient, req)

	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	if string(body) != `{"name":"Refactoring"}` {
		t.Fatalf("the caller must still read the body, got %s", body)
	}
	if len(*logs) != 2 || (*logs)[0].Message != "GET Request from ORG_x:AliceA to BookOverflow" ||
		(*logs)[1].Message != "GET Response from BookOverflow to ORG_x:AliceA" {
		t.Fatalf("unexpected logs %+v", *logs)
	}
	if !strings.Contains((*logs)[0].Body, `"Endpoint":"BookOverflow/suggestion?email=a%40b.c"`) {
		t.Fatalf("the request should name the endpoint, got %s", (*logs)[0].Body)
	}
	if !strings.Contains((*logs)[1].Body, `"ResponseCode":200`) {
		t.Fatalf("the response should carry the status, got %s", (*logs)[1].Body)
	}
}
