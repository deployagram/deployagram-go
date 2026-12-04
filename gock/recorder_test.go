package gock

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	loggerclient "github.com/deployagram/deployagram-go/logger-client"
	gockpkg "github.com/h2non/gock"
)

type posted struct {
	Message string `json:"message"`
	Target  string `json:"target"`
	Body    string `json:"body"`
}

func collectorStub(t *testing.T) (*loggerclient.Client, *[]posted) {
	t.Helper()
	var logs []posted
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		var entry posted
		_ = json.Unmarshal(data, &entry)
		logs = append(logs, entry)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	return loggerclient.New(server.URL), &logs
}

func TestStubbedCallIsRecordedAsRequestAndResponse(t *testing.T) {
	gockpkg.Intercept()
	t.Cleanup(gockpkg.Off)
	client, logs := collectorStub(t)
	recorder := NewRecorder(client, "BookOverflow")
	recorder.Stub(http.MethodGet, "http://classicbooks.test/ClassicBooks/random",
		Callee{Name: "ClassicBooks", Endpoint: "ClassicBooks/random"}, http.StatusOK, `{"name":"Refactoring"}`)

	resp, err := http.Get("http://classicbooks.test/ClassicBooks/random")

	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("the stub should answer, got %v %v", resp, err)
	}
	if len(*logs) != 2 || (*logs)[0].Message != "GET Request from BookOverflow to ClassicBooks" ||
		(*logs)[1].Message != "GET Response from ClassicBooks to BookOverflow" {
		t.Fatalf("unexpected logs %+v", *logs)
	}
}
