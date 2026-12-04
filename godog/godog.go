// Package godog instruments Godog (Cucumber for Go) scenarios. Each scenario's Before hook posts the
// routing to the Proxy, and its After hook marks the scenario's end on the Collector, named
// "<Name>.<scenario name>". Call Instrument once, from the ScenarioInitializer.
package godog

import (
	"context"
	"errors"

	godogcore "github.com/cucumber/godog"
	"github.com/deployagram/deployagram-go/core"
	"github.com/deployagram/deployagram-go/gotest"
)

// Config describes one instrumented feature set.
type Config struct {
	// Name prefixes each scenario's end mark.
	Name string
	// ProxyConfig returns the routing for a scenario. Nil means no routing is posted.
	ProxyConfig func() map[string]string
}

// Instrument adds the Deployagram hooks to the scenario context.
func Instrument(sc *godogcore.ScenarioContext, config Config) {
	sc.Before(func(ctx context.Context, scenario *godogcore.Scenario) (context.Context, error) {
		return ctx, postRouting(ctx, config)
	})
	sc.After(func(ctx context.Context, scenario *godogcore.Scenario, _ error) (context.Context, error) {
		return ctx, gotest.MarkTestEnd(ctx, config.Name+"."+scenario.Name)
	})
}

func postRouting(ctx context.Context, config Config) error {
	if config.ProxyConfig == nil {
		return nil
	}
	routing := config.ProxyConfig()
	if len(routing) == 0 {
		return nil
	}
	env := gotest.Environment()
	if env == nil || env.ProxyURL == "" {
		return errors.New("deployagram: no running Proxy to route through")
	}
	return core.PostProxyConfig(ctx, env.ProxyURL, routing)
}
