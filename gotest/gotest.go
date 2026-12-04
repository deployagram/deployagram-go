// Package gotest instruments tests written with the standard testing package. It mirrors the Java
// JUnit 5 annotations and the Node @deployagram/vitest helper, with two Go differences: there are
// no annotations, so the configuration is passed in code, and the end of each test is marked with
// t.Cleanup, which also runs after t.Fatal and after subtests.
//
// Call Main from TestMain once per package:
//
//	func TestMain(m *testing.M) { os.Exit(gotest.Main(m)) }
//
// Then call Setup at the top of each test:
//
//	deployagram := gotest.Setup(t, gotest.Config{Name: "ReceiveEmailTest", ProxyConfig: proxyConfig})
package gotest

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/deployagram/deployagram-go/core"
	"github.com/deployagram/deployagram-go/environment"
	loggerclient "github.com/deployagram/deployagram-go/logger-client"
)

// Config describes one instrumented test suite.
type Config struct {
	// Name prefixes each test's end mark, so a test is marked as "<Name>.<test name>".
	Name string
	// ProxyConfig routes HTTP calls through the Proxy. It is posted before each test.
	ProxyConfig map[string]string
}

// Suite is what a test reads from Setup.
type Suite struct {
	// ProxyURL is the address on this machine of the Proxy. Send requests here, not to the app.
	ProxyURL string
	// Logger writes to the Collector, for tests that record their own traffic.
	Logger *loggerclient.Client
}

var running *environment.Environment

// Main starts the Collector and Proxy once for the package, runs the tests, and stops only what
// it started. Use it from TestMain. It returns the exit code for os.Exit.
func Main(m *testing.M) int {
	return MainWith(m, environment.Options{}, nil)
}

// MainWith is Main with options for the environment, and an optional before hook. The hook runs
// after the Collector and Proxy are up, for example to start a Kafka stack and point the Collector
// at it. It returns a function that the run calls after the tests, before the environment stops.
func MainWith(m *testing.M, opts environment.Options, before func(context.Context, *environment.Environment) (func(), error)) int {
	ctx := context.Background()
	env, err := environment.Start(ctx, opts)
	if err != nil {
		fmt.Fprintln(os.Stderr, "deployagram: could not start the environment:", err)
		return 1
	}
	running = env
	after := func() {}
	if before != nil {
		if after, err = before(ctx, env); err != nil {
			fmt.Fprintln(os.Stderr, "deployagram: setup failed:", err)
			env.Stop()
			running = nil
			return 1
		}
	}
	code := m.Run()
	after()
	env.Stop()
	running = nil
	return code
}

// Setup posts the suite's proxy configuration and arranges for the test's end to be marked on the
// Collector. Call it first in each test or subtest.
func Setup(t *testing.T, config Config) *Suite {
	t.Helper()
	if running == nil {
		t.Fatal("deployagram: Setup called without Main in TestMain")
	}
	if len(config.ProxyConfig) > 0 {
		if err := core.PostProxyConfig(context.Background(), running.ProxyURL, config.ProxyConfig); err != nil {
			t.Fatalf("deployagram: %v", err)
		}
	}
	sequenceDiagramID := config.Name + "." + sequenceName(t.Name())
	t.Cleanup(func() {
		if err := running.Logger.MarkEnd(context.Background(), sequenceDiagramID); err != nil {
			t.Errorf("deployagram: could not mark the end of %s: %v", sequenceDiagramID, err)
		}
	})
	return &Suite{ProxyURL: running.ProxyURL, Logger: running.Logger}
}

// sequenceName drops the top-level test's name, so a subtest TestReceiveEmail/acceptsAnEmailRequest
// is marked as acceptsAnEmailRequest, as a JUnit or Vitest test is. A top-level test keeps its name.
func sequenceName(testName string) string {
	parts := strings.Split(testName, "/")
	if len(parts) == 1 {
		return testName
	}
	return strings.Join(parts[1:], ".")
}

// Environment returns the running Collector and Proxy, or nil when no run is in progress. Helpers for
// other test frameworks (such as the Ginkgo adapter) use it.
func Environment() *environment.Environment {
	return running
}

// MarkTestEnd marks the end of the sequence diagram with the given name on the Collector. Use it when the
// framework has no per-test cleanup, as Ginkgo does not.
func MarkTestEnd(ctx context.Context, sequenceDiagramID string) error {
	if running == nil {
		return fmt.Errorf("deployagram: MarkTestEnd called outside a run")
	}
	return running.Logger.MarkEnd(ctx, sequenceDiagramID)
}
