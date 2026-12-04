// Package gock records calls answered by github.com/h2non/gock. A stubbed call never reaches the
// Deployagram HTTP Proxy, so this package posts the request and response to the Collector itself, in
// the Proxy's log format, as the httpmock package does for jarcoal/httpmock.
package gock

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/deployagram/deployagram-go/api"
	loggerclient "github.com/deployagram/deployagram-go/logger-client"
	gockpkg "github.com/h2non/gock"
)

const (
	protocol      = "HTTP"
	reportTimeout = 5 * time.Second
)

// Callee is a stubbed service: its name on the diagram, and the path the stub answers.
type Callee struct {
	// Name is the callee's name on the diagram, for example "ClassicBooks".
	Name string
	// Endpoint is the path without the leading slash, for example "ClassicBooks/random".
	Endpoint string
}

type stub struct {
	callee Callee
	status int
	body   string
}

// Recorder reports the stubbed calls it knows about to the Collector.
type Recorder struct {
	logger *loggerclient.Client
	caller string
	mu     sync.Mutex
	stubs  map[string]stub
}

// NewRecorder returns a recorder for calls made by caller, for example "BookOverflow". It observes every
// call gock matches.
func NewRecorder(logger *loggerclient.Client, caller string) *Recorder {
	r := &Recorder{logger: logger, caller: caller, stubs: map[string]stub{}}
	gockpkg.Observe(r.observe)
	return r
}

// Stub answers method and url with status and body, persistently, and records each call.
func (r *Recorder) Stub(method, url string, callee Callee, status int, body string) {
	r.mu.Lock()
	r.stubs[key(method, url)] = stub{callee: callee, status: status, body: body}
	r.mu.Unlock()
	request := gockpkg.New(url)
	request.Method = strings.ToUpper(method)
	request.Persist().Reply(status).BodyString(body)
}

func (r *Recorder) observe(req *http.Request, _ gockpkg.Mock) {
	r.mu.Lock()
	s, ok := r.stubs[key(req.Method, req.URL.String())]
	r.mu.Unlock()
	if !ok {
		return
	}
	requestBody := readAndRestore(&req.Body)
	r.report(api.Log{
		Protocol: protocol,
		Source:   r.caller,
		Target:   s.callee.Name,
		Message:  fmt.Sprintf("%s Request from %s to %s", req.Method, r.caller, s.callee.Name),
		Body:     marshal(map[string]any{"Headers": req.Header, "Body": string(requestBody), "Endpoint": s.callee.Endpoint}),
	})
	r.report(api.Log{
		Protocol: protocol,
		Source:   s.callee.Name,
		Target:   r.caller,
		Message:  fmt.Sprintf("%s Response from %s to %s", req.Method, s.callee.Name, r.caller),
		Body:     marshal(map[string]any{"Headers": map[string]any{"Content-Type": []string{"application/json"}}, "Body": s.body, "ResponseCode": s.status}),
	})
}

func (r *Recorder) report(entry api.Log) {
	ctx, cancel := context.WithTimeout(context.Background(), reportTimeout)
	defer cancel()
	if err := r.logger.Log(ctx, entry); err != nil {
		fmt.Fprintf(os.Stderr, "deployagram: could not record an HTTP call: %v\n", err)
	}
}

func key(method, url string) string {
	return strings.ToUpper(method) + " " + url
}

func readAndRestore(body *io.ReadCloser) []byte {
	if *body == nil {
		return nil
	}
	data, err := io.ReadAll(*body)
	if err != nil {
		return nil
	}
	*body = io.NopCloser(bytes.NewReader(data))
	return data
}

func marshal(value any) string {
	data, err := json.Marshal(value)
	if err != nil {
		return "{}"
	}
	return string(data)
}
