// Package callrecorder records one HTTP call between two apps, for a test that calls the app directly. It is the Go
// counterpart of the JVM call-recorder package.
//
// A Proxy can record a test's call to the application under test, but only if the test sends the call through the
// Proxy. Without one, nothing records that call. This package records it from the test instead, so no Proxy is
// needed. The request is recorded when it is sent, and the response when it has arrived. Each is written to the
// Collector in the same format as the Proxy, so the call appears on the same sequence diagram.
package callrecorder

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/deployagram/deployagram-go/api"
	loggerclient "github.com/deployagram/deployagram-go/logger-client"
)

const (
	protocol      = "HTTP"
	reportTimeout = 5 * time.Second
)

// Recorder records calls from caller to callee.
type Recorder struct {
	logger *loggerclient.Client
	caller string
	callee string
}

// New returns a recorder for calls from caller to callee. Names are as the diagram shows them, namespaced where the
// app belongs to another organisation.
func New(logger *loggerclient.Client, caller, callee string) *Recorder {
	return &Recorder{logger: logger, caller: caller, callee: callee}
}

// Do sends req with client, recording the request before it is sent and the response once it arrives. The response
// body is read and put back, so the caller can read it too.
func (r *Recorder) Do(client *http.Client, req *http.Request) (*http.Response, error) {
	requestBody, err := readAndRestore(&req.Body)
	if err != nil {
		return nil, err
	}
	r.RecordRequest(req.Method, req.URL.RequestURI(), req.Header, requestBody)
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	responseBody, err := readAndRestore(&resp.Body)
	if err != nil {
		return nil, err
	}
	r.RecordResponse(req.Method, resp.StatusCode, resp.Header, responseBody)
	return resp, nil
}

// RecordRequest records the request, from the caller to the callee. endpoint is the path and query; the leading slash
// is dropped.
func (r *Recorder) RecordRequest(method, endpoint string, headers http.Header, body []byte) {
	r.record(r.caller, r.callee, fmt.Sprintf("%s Request from %s to %s", method, r.caller, r.callee),
		marshal(map[string]any{
			"Headers":  headers,
			"Body":     nullableBody(body),
			"Endpoint": strings.TrimPrefix(endpoint, "/"),
		}))
}

// RecordResponse records the response, from the callee back to the caller.
func (r *Recorder) RecordResponse(method string, status int, headers http.Header, body []byte) {
	r.record(r.callee, r.caller, fmt.Sprintf("%s Response from %s to %s", method, r.callee, r.caller),
		marshal(map[string]any{
			"Headers":      headers,
			"Body":         nullableBody(body),
			"ResponseCode": status,
		}))
}

func (r *Recorder) record(source, target, message, body string) {
	ctx, cancel := context.WithTimeout(context.Background(), reportTimeout)
	defer cancel()
	entry := api.Log{Protocol: protocol, Source: source, Target: target, Message: message, Body: body}
	if err := r.logger.Log(ctx, entry); err != nil {
		fmt.Fprintf(os.Stderr, "deployagram: could not record an HTTP call: %v\n", err)
	}
}

// nullableBody is the body as a string, or nil (JSON null) when there is none, as the Proxy writes it.
func nullableBody(body []byte) any {
	if len(body) == 0 {
		return nil
	}
	return string(body)
}

func readAndRestore(body *io.ReadCloser) ([]byte, error) {
	if *body == nil {
		return nil, nil
	}
	data, err := io.ReadAll(*body)
	if err != nil {
		return nil, err
	}
	*body = io.NopCloser(bytes.NewReader(data))
	return data, nil
}

func marshal(value any) string {
	data, err := json.Marshal(value)
	if err != nil {
		return "{}"
	}
	return string(data)
}
