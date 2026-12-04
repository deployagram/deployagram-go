// Package httpmock records the calls a test double answers, for libraries that stub HTTP in-process.
// A stubbed call never reaches the Deployagram HTTP Proxy, so the Proxy cannot record it. This package
// posts the request and the response to the Collector itself, in the same log format the Proxy uses,
// as the Node @deployagram/nock and @deployagram/msw packages do.
//
// Use it with github.com/jarcoal/httpmock: wrap each responder with Recorder.Wrap.
package httpmock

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
	jarcoal "github.com/jarcoal/httpmock"
)

const (
	protocol      = "HTTP"
	reportTimeout = 5 * time.Second
)

// Callee is a stubbed service: its name on the diagram, and the URL the application calls it at.
type Callee struct {
	// Name is the callee's name on the diagram, for example "ClassicBooks".
	Name string
	// Endpoint is the path the stub answers, without the leading slash, for example "ClassicBooks/random".
	Endpoint string
}

// Recorder reports the calls it wraps to the Collector.
type Recorder struct {
	logger *loggerclient.Client
	caller string
}

// NewRecorder returns a recorder that reports calls made by caller, for example "BookOverflow".
func NewRecorder(logger *loggerclient.Client, caller string) *Recorder {
	return &Recorder{logger: logger, caller: caller}
}

// Wrap returns a responder that records the request and the response for callee, and answers with what
// the wrapped responder answers.
func (r *Recorder) Wrap(callee Callee, responder jarcoal.Responder) jarcoal.Responder {
	return func(req *http.Request) (*http.Response, error) {
		requestBody, err := readAndRestore(req)
		if err != nil {
			return nil, err
		}
		r.report(api.Log{
			Protocol: protocol,
			Source:   r.caller,
			Target:   callee.Name,
			Message:  fmt.Sprintf("%s Request from %s to %s", req.Method, r.caller, callee.Name),
			Body:     requestJSON(req, requestBody, callee.Endpoint),
		})
		resp, err := responder(req)
		if err != nil {
			return nil, err
		}
		responseBody, err := readAndRestoreResponse(resp)
		if err != nil {
			return nil, err
		}
		r.report(api.Log{
			Protocol: protocol,
			Source:   callee.Name,
			Target:   r.caller,
			Message:  fmt.Sprintf("%s Response from %s to %s", req.Method, callee.Name, r.caller),
			Body:     responseJSON(resp, responseBody),
		})
		return resp, nil
	}
}

// Stub registers responder for method and url, wrapped so the call is recorded. It is a convenience for
// jarcoal.RegisterResponder with Wrap.
func (r *Recorder) Stub(method, url string, callee Callee, responder jarcoal.Responder) {
	jarcoal.RegisterResponder(method, url, r.Wrap(callee, responder))
}

func (r *Recorder) report(entry api.Log) {
	ctx, cancel := context.WithTimeout(context.Background(), reportTimeout)
	defer cancel()
	if err := r.logger.Log(ctx, entry); err != nil {
		fmt.Fprintf(os.Stderr, "deployagram: could not record an HTTP call: %v\n", err)
	}
}

func requestJSON(req *http.Request, body []byte, endpoint string) string {
	return marshal(map[string]any{
		"Headers":  headers(req.Header),
		"Body":     string(body),
		"Endpoint": endpoint,
	})
}

func responseJSON(resp *http.Response, body []byte) string {
	return marshal(map[string]any{
		"Headers":      headers(resp.Header),
		"Body":         string(body),
		"ResponseCode": resp.StatusCode,
	})
}

func headers(header http.Header) map[string][]string {
	out := make(map[string][]string, len(header))
	for name, values := range header {
		out[name] = values
	}
	return out
}

func marshal(value any) string {
	data, err := json.Marshal(value)
	if err != nil {
		return "{}"
	}
	return strings.TrimSpace(string(data))
}

// readAndRestore reads a request body, and puts it back so the wrapped responder can read it too.
func readAndRestore(req *http.Request) ([]byte, error) {
	if req.Body == nil {
		return nil, nil
	}
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	req.Body = io.NopCloser(bytes.NewReader(body))
	return body, nil
}

func readAndRestoreResponse(resp *http.Response) ([]byte, error) {
	if resp.Body == nil {
		return nil, nil
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	resp.Body = io.NopCloser(bytes.NewReader(body))
	return body, nil
}
