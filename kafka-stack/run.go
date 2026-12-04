package kafkastack

import (
	"context"
	"sync"

	"github.com/deployagram/deployagram-go/environment"
)

var (
	runMu   sync.Mutex
	current *Stack
)

// EnvironmentOptions are the environment options a Kafka run needs: a Collector in runtime configuration mode,
// which accepts the broker and registry addresses. Pass them to gotest.MainWith.
func EnvironmentOptions() environment.Options {
	return environment.Options{
		LoggerEnvironment: map[string]string{
			"KAFKA_BROKER_LOCATION_MODE":    "RUNTIME",
			"SCHEMA_REGISTRY_LOCATION_MODE": "RUNTIME",
		},
	}
}

// BeforeRun starts the broker and registry for the run, and points the Collector at them. Pass it to
// gotest.MainWith. Tests then read the addresses from Current.
func BeforeRun(ctx context.Context, env *environment.Environment) (func(), error) {
	stack, err := Start(ctx)
	if err != nil {
		return nil, err
	}
	if err := stack.ConfigureCollector(ctx, env.Logger); err != nil {
		stack.Stop()
		return nil, err
	}
	runMu.Lock()
	current = stack
	runMu.Unlock()
	return func() {
		runMu.Lock()
		current = nil
		runMu.Unlock()
		stack.Stop()
	}, nil
}

// Current returns the stack started by BeforeRun, or nil outside a run.
func Current() *Stack {
	runMu.Lock()
	defer runMu.Unlock()
	return current
}
