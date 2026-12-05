package godog_test

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"

	cucumber "github.com/cucumber/godog"
	"github.com/deployagram/deployagram-go/environment"
	deployagramgodog "github.com/deployagram/deployagram-go/godog"
	"github.com/deployagram/deployagram-go/gotest"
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

// adder holds the numbers a scenario is working with.
type adder struct {
	a, b, sum int
}

func (x *adder) givenNumbers(a, b int) error {
	x.a, x.b = a, b
	return nil
}

func (x *adder) whenAdded() error {
	x.sum = x.a + x.b
	return nil
}

func (x *adder) thenSumIs(want int) error {
	if x.sum != want {
		return fmt.Errorf("sum is %d, want %d", x.sum, want)
	}
	return nil
}

func initializeScenario(sc *cucumber.ScenarioContext) {
	x := &adder{}
	deployagramgodog.Instrument(sc, deployagramgodog.Config{
		Name: "EmailerFeatures",
		ProxyConfig: func() map[string]string {
			return map[string]string{"Emailer/add": "http://host.docker.internal:9/Emailer/add"}
		},
	})
	sc.Step(`^the numbers (\d+) and (\d+)$`, func(a, b int) error { return x.givenNumbers(a, b) })
	sc.Step(`^they are added$`, x.whenAdded)
	sc.Step(`^the sum is (\d+)$`, x.thenSumIs)
}

func TestFeatures(t *testing.T) {
	suite := cucumber.TestSuite{
		Name:                "EmailerFeatures",
		ScenarioInitializer: initializeScenario,
		Options: &cucumber.Options{
			Format:   "progress",
			Paths:    []string{"features"},
			TestingT: t,
		},
	}
	if status := suite.Run(); status != 0 {
		t.Fatalf("the feature run failed with status %d", status)
	}

	mu.Lock()
	defer mu.Unlock()
	for _, want := range []string{"EmailerFeatures.two and two make four", "EmailerFeatures.zero leaves a number unchanged"} {
		if !contains(markedEnds, want) {
			t.Errorf("no end mark for %q; marks were %v", want, markedEnds)
		}
	}
	if len(routings) < 2 || !strings.Contains(routings[0], "Emailer/add") {
		t.Errorf("each scenario's routing was not posted to the Proxy; posts were %v", routings)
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
