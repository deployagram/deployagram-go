package ginkgo_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/deployagram/deployagram-go/environment"
	"github.com/deployagram/deployagram-go/gotest"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
)

// The collector and the Proxy are stubs, so these tests need no Docker. They record what the hooks send.
var (
	mu         sync.Mutex
	markedEnds []string
	routings   []string
)

func TestMain(m *testing.M) {
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/log/markEnd/") {
			mu.Lock()
			markedEnds = append(markedEnds, strings.TrimPrefix(r.URL.Path, "/log/markEnd/"))
			mu.Unlock()
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer collector.Close()
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/addNewConfigToProxy" {
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			routings = append(routings, string(body))
			mu.Unlock()
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer proxy.Close()
	os.Exit(gotest.MainWith(m, environment.Options{LoggerURL: collector.URL, ProxyURL: proxy.URL}, nil))
}

func TestInstrumentedSpecsAreMarkedAndRouted(t *testing.T) {
	gomega.RegisterFailHandler(ginkgo.Fail)
	if !ginkgo.RunSpecs(t, "Instrumented Ginkgo suite") {
		t.Fatal("the instrumented specs failed")
	}

	mu.Lock()
	defer mu.Unlock()
	for _, want := range []string{"EmailerSuite.first spec", "EmailerSuite.second spec"} {
		if !contains(markedEnds, want) {
			t.Errorf("no end mark for %q; marks were %v", want, markedEnds)
		}
	}
	if len(routings) == 0 || !strings.Contains(routings[0], "Emailer/email") {
		t.Errorf("the spec's routing was not posted to the Proxy; posts were %v", routings)
	}
}

func contains(values []string, want string) bool {
	for _, v := range values {
		if v == want {
			return true
		}
	}
	return false
}
