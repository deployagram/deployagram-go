package httpmock

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	jarcoal "github.com/jarcoal/httpmock"
)

func TestStubIsActivatedRegisteredAndRecorded(t *testing.T) {
	jarcoal.Activate()
	t.Cleanup(jarcoal.DeactivateAndReset)
	client, logs := collectorStub(t)
	recorder := NewRecorder(client, "BookOverflow")
	recorder.Stub(http.MethodGet, "http://classicbooks-stub.test/ClassicBooks/random",
		Callee{Name: "ClassicBooks", Endpoint: "ClassicBooks/random"},
		func(*http.Request) (*http.Response, error) {
			return jarcoal.NewStringResponse(http.StatusOK, `{"name":"Refactoring"}`), nil
		})

	resp, err := http.Get("http://classicbooks-stub.test/ClassicBooks/random")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	if string(body) != `{"name":"Refactoring"}` {
		t.Fatalf("the registered stub must answer, got %s", body)
	}
	if len(*logs) != 2 {
		t.Fatalf("expected the call to be recorded both ways, got %+v", *logs)
	}
}

func TestErrorFromTheResponderReachesTheCallerAndOnlyTheRequestIsRecorded(t *testing.T) {
	client, logs := collectorStub(t)
	recorder := NewRecorder(client, "BookOverflow")
	failing := func(*http.Request) (*http.Response, error) {
		return nil, errors.New("connection refused")
	}
	wrapped := recorder.Wrap(Callee{Name: "ClassicBooks", Endpoint: "ClassicBooks/random"}, failing)

	req, _ := http.NewRequest(http.MethodGet, "http://classicbooks/ClassicBooks/random", nil)
	if _, err := wrapped(req); err == nil || err.Error() != "connection refused" {
		t.Fatalf("the responder's error must reach the caller, got %v", err)
	}
	if len(*logs) != 1 || (*logs)[0].Body["message"] == nil {
		// The request is recorded before the responder runs, and no response exists to record.
		t.Fatalf("expected only the request to be recorded, got %+v", *logs)
	}
}

func TestNonOKStatusIsRecordedAsTheResponseCode(t *testing.T) {
	client, logs := collectorStub(t)
	recorder := NewRecorder(client, "BookOverflow")
	notFound := func(*http.Request) (*http.Response, error) {
		return jarcoal.NewStringResponse(http.StatusNotFound, "no such book"), nil
	}
	wrapped := recorder.Wrap(Callee{Name: "ClassicBooks", Endpoint: "ClassicBooks/random"}, notFound)

	req, _ := http.NewRequest(http.MethodGet, "http://classicbooks/ClassicBooks/random", nil)
	resp, err := wrapped(req)
	if err != nil || resp.StatusCode != http.StatusNotFound {
		t.Fatalf("the stub's 404 must reach the caller, got %v %v", resp, err)
	}
	if len(*logs) != 2 {
		t.Fatalf("expected a request and a response, got %+v", *logs)
	}
	if code := (*logs)[1].Body["body"].(string); !strings.Contains(code, `"ResponseCode":404`) {
		t.Fatalf("the response log must carry 404, got %s", code)
	}
}
