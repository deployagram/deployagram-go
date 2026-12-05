package gock

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	gockpkg "github.com/h2non/gock"
)

// logBody decodes the JSON body of a posted log.
func logBody(t *testing.T, p posted) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal([]byte(p.Body), &out); err != nil {
		t.Fatalf("log body is not JSON: %q: %v", p.Body, err)
	}
	return out
}

func TestUnstubbedCallIsNotRecorded(t *testing.T) {
	gockpkg.Intercept()
	t.Cleanup(gockpkg.Off)
	client, logs := collectorStub(t)
	recorder := NewRecorder(client, "BookOverflow")
	recorder.Stub(http.MethodGet, "http://unstubbed-a.test/ClassicBooks/random",
		Callee{Name: "ClassicBooks", Endpoint: "ClassicBooks/random"}, http.StatusOK, `{}`)

	// A different URL is not stubbed, so gock cannot answer it and the recorder must stay silent.
	_, _ = http.Get("http://unstubbed-b.test/ClassicBooks/random")

	if len(*logs) != 0 {
		t.Fatalf("an unstubbed call must not be recorded, got %+v", *logs)
	}
}

func TestPostBodyIsRecorded(t *testing.T) {
	gockpkg.Intercept()
	t.Cleanup(gockpkg.Off)
	client, logs := collectorStub(t)
	recorder := NewRecorder(client, "BookOverflow")
	recorder.Stub(http.MethodPost, "http://post-body.test/Emailer/email",
		Callee{Name: "Emailer", Endpoint: "Emailer/email"}, http.StatusAccepted, `{"sent":true}`)

	resp, err := http.Post("http://post-body.test/Emailer/email", "application/json",
		strings.NewReader(`{"to":"reader@example.test"}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()

	if len(*logs) != 2 {
		t.Fatalf("expected a request and a response, got %+v", *logs)
	}
	request := logBody(t, (*logs)[0])
	if !strings.Contains(request["Body"].(string), `"to":"reader@example.test"`) {
		t.Fatalf("the request body must be recorded, got %v", request)
	}
	if request["Endpoint"] != "Emailer/email" {
		t.Fatalf("the endpoint must be recorded, got %v", request["Endpoint"])
	}
}

func TestErrorStatusIsRecordedAsTheResponseCode(t *testing.T) {
	gockpkg.Intercept()
	t.Cleanup(gockpkg.Off)
	client, logs := collectorStub(t)
	recorder := NewRecorder(client, "BookOverflow")
	recorder.Stub(http.MethodGet, "http://server-error.test/ClassicBooks/random",
		Callee{Name: "ClassicBooks", Endpoint: "ClassicBooks/random"}, http.StatusInternalServerError, `{"error":"boom"}`)

	resp, err := http.Get("http://server-error.test/ClassicBooks/random")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusInternalServerError || string(body) != `{"error":"boom"}` {
		t.Fatalf("the stub's error must reach the caller, got %d %s", resp.StatusCode, body)
	}
	if len(*logs) != 2 {
		t.Fatalf("expected a request and a response, got %+v", *logs)
	}
	if code := logBody(t, (*logs)[1])["ResponseCode"]; code != float64(http.StatusInternalServerError) {
		t.Fatalf("the response code must be 500, got %v", code)
	}
}
