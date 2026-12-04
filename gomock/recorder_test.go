package gomock

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/deployagram/deployagram-go/api"
	loggerclient "github.com/deployagram/deployagram-go/logger-client"
)

type emailRequest struct {
	Email string `json:"email"`
}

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

var emailer = Callee{Name: "ORG_x:Emailer", Endpoint: "Emailer/email"}

func TestAnsweredCallIsRecordedAsRequestAndNoContent(t *testing.T) {
	client, logs := collectorStub(t)

	err := NewRecorder(client, "DontForget").Record(emailer, "POST", emailRequest{Email: "a@b.c"}, func() error { return nil })

	if err != nil || len(*logs) != 2 {
		t.Fatalf("expected no error and two logs, got %v and %d", err, len(*logs))
	}
	if (*logs)[0].Message != "POST Request from DontForget to ORG_x:Emailer" || (*logs)[0].Target != "ORG_x:Emailer" {
		t.Fatalf("unexpected request log %+v", (*logs)[0])
	}
	if (*logs)[1].Message != "POST Response from ORG_x:Emailer to DontForget" {
		t.Fatalf("unexpected response log %+v", (*logs)[1])
	}
	var response map[string]any
	_ = json.Unmarshal([]byte((*logs)[1].Body), &response)
	if response["ResponseCode"] != float64(http.StatusNoContent) {
		t.Fatalf("expected 204 in the response, got %v", response)
	}
}

func TestFailedCallIsRecordedAsErrorAndReturnsTheError(t *testing.T) {
	client, logs := collectorStub(t)
	want := errors.New("refused")

	err := NewRecorder(client, "DontForget").Record(emailer, "POST", emailRequest{}, func() error { return want })

	if err != want {
		t.Fatalf("the mock's error must be returned unchanged, got %v", err)
	}
	var response map[string]any
	_ = json.Unmarshal([]byte((*logs)[1].Body), &response)
	if response["ResponseCode"] != float64(http.StatusInternalServerError) {
		t.Fatalf("expected 500, got %v", response)
	}
}
