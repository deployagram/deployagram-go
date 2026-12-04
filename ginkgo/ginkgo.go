// Package ginkgo instruments Ginkgo v2 suites. Ginkgo has no per-spec cleanup like t.Cleanup, so this
// package uses an AfterEach to mark each spec's end on the Collector, named by the spec's It text, and a
// BeforeEach to post the spec's Proxy routing. Call Instrument from inside the suite's Describe block.
//
//	var _ = deployagramginkgo.Instrument(deployagramginkgo.Config{Name: "SuggestionProcessingTest", ...})
package ginkgo

import (
	"context"

	"github.com/deployagram/deployagram-go/core"
	"github.com/deployagram/deployagram-go/gotest"
	ginkgo "github.com/onsi/ginkgo/v2"
)

// Config describes one instrumented suite.
type Config struct {
	// Name prefixes each spec's end mark, so a spec is marked as "<Name>.<It text>".
	Name string
	// ProxyConfig returns the routing for the spec. It is called before each spec, so a spec can use a
	// port that is only known once it starts. Nil means no routing is posted.
	ProxyConfig func() map[string]string
}

// Instrument installs the BeforeEach and AfterEach hooks for the enclosing container. It returns true so it
// can be used in a package-level var.
func Instrument(config Config) bool {
	ginkgo.BeforeEach(func() {
		if config.ProxyConfig == nil {
			return
		}
		routing := config.ProxyConfig()
		if len(routing) == 0 {
			return
		}
		env := gotest.Environment()
		if env == nil || env.ProxyURL == "" {
			ginkgo.Fail("deployagram: no running Proxy to route through")
		}
		if err := core.PostProxyConfig(context.Background(), env.ProxyURL, routing); err != nil {
			ginkgo.Fail("deployagram: " + err.Error())
		}
	})
	ginkgo.AfterEach(func() {
		report := ginkgo.CurrentSpecReport()
		id := config.Name + "." + report.LeafNodeText
		if err := gotest.MarkTestEnd(context.Background(), id); err != nil {
			ginkgo.Fail("deployagram: could not mark the end of " + id + ": " + err.Error())
		}
	})
	return true
}
