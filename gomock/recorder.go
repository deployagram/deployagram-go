// Package gomock records the calls a mock answers, for tests that use a generated mock (go.uber.org/mock, mockgen)
// in place of a service. A mocked call never reaches the Deployagram HTTP Proxy, so the Proxy cannot record it. This
// package posts the request and the response to the Collector itself, in the same log format the Proxy uses, as the
// httpmock package does for HTTP stubs.
//
// Use it inside the mock's DoAndReturn: the mock's answer runs between the request and the response.
package gomock

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/deployagram/deployagram-go/api"
	loggerclient "github.com/deployagram/deployagram-go/logger-client"
)

const (
	protocol        = "HTTP"
	reportTimeout   = 5 * time.Second
	statusNoContent = http.StatusNoContent
	statusError     = http.StatusInternalServerError
)

// Callee is a mocked service: its name on the diagram, and the path it answers, without the leading slash.
type Callee struct {
	// Name is the callee's name on the diagram, for example "ORG_ctm_01m2zttafctbr81r36aem7z8qw:Emailer".
	Name string
	// Endpoint is the path, for example "Emailer/email".
	Endpoint string
}

// Recorder reports the calls it records to the Collector.
type Recorder struct {
	logger *loggerclient.Client
	caller string
}

// NewRecorder returns a recorder for calls made by caller, for example "DontForget".
func NewRecorder(logger *loggerclient.Client, caller string) *Recorder {
	return &Recorder{logger: logger, caller: caller}
}

// Record records a call to the callee: the request (the argument, as JSON), then runs answer, then the response.
// A nil error from answer is recorded as 204 No Content, as an HTTP service answers an accepted request. Any other
// error is recorded as 500. The error from answer is returned unchanged, so the mock's behaviour is the same.
func (r *Recorder) Record(callee Callee, method string, request any, answer func() error) error {
	r.report(api.Log{
		Protocol: protocol,
		Source:   r.caller,
		Target:   callee.Name,
		Message:  fmt.Sprintf("%s Request from %s to %s", method, r.caller, callee.Name),
		Body:     marshal(map[string]any{"Headers": jsonHeaders(), "Body": marshal(request), "Endpoint": callee.Endpoint}),
	})
	err := answer()
	status := statusNoContent
	if err != nil {
		status = statusError
	}
	r.report(api.Log{
		Protocol: protocol,
		Source:   callee.Name,
		Target:   r.caller,
		Message:  fmt.Sprintf("%s Response from %s to %s", method, callee.Name, r.caller),
		Body:     marshal(map[string]any{"Headers": jsonHeaders(), "Body": "", "ResponseCode": status}),
	})
	return err
}

func (r *Recorder) report(entry api.Log) {
	ctx, cancel := context.WithTimeout(context.Background(), reportTimeout)
	defer cancel()
	if err := r.logger.Log(ctx, entry); err != nil {
		fmt.Fprintf(os.Stderr, "deployagram: could not record a mocked call: %v\n", err)
	}
}

func jsonHeaders() map[string][]string {
	return map[string][]string{"Content-Type": {"application/json"}}
}

func marshal(value any) string {
	data, err := json.Marshal(value)
	if err != nil {
		return "{}"
	}
	return string(data)
}
