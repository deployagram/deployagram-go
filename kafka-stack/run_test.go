package kafkastack

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	loggerclient "github.com/deployagram/deployagram-go/logger-client"
)

func TestEnvironmentOptionsAskTheCollectorForRuntimeLocations(t *testing.T) {
	opts := EnvironmentOptions()

	for _, key := range []string{"KAFKA_BROKER_LOCATION_MODE", "SCHEMA_REGISTRY_LOCATION_MODE"} {
		if got := opts.LoggerEnvironment[key]; got != "RUNTIME" {
			t.Fatalf("%s must be RUNTIME so the Collector accepts the addresses, got %q", key, got)
		}
	}
}

func TestCurrentIsNilOutsideARun(t *testing.T) {
	if Current() != nil {
		t.Fatal("Current must be nil when no run has started a stack")
	}
}

func TestCollectorAddressesUseTheAliasesOfTheRun(t *testing.T) {
	stack := &Stack{kafkaAlias: "kafka-abc123", registryAlias: "schema-registry-abc123"}

	if got := stack.CollectorBootstrap(); got != "PLAINTEXT://kafka-abc123:29092" {
		t.Fatalf("the Collector must reach the broker by its alias on the network, got %s", got)
	}
	if got := stack.CollectorRegistryURL(); got != "http://schema-registry-abc123:8081" {
		t.Fatalf("the Collector must reach the registry by its alias on the network, got %s", got)
	}
}

func TestConfigureCollectorPostsTheBrokerAndRegistryAddresses(t *testing.T) {
	var mu sync.Mutex
	posted := map[string]string{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		var body map[string]string
		_ = json.Unmarshal(data, &body)
		mu.Lock()
		for k, v := range body {
			posted[r.Method+" "+r.URL.Path+" "+k] = v
		}
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	stack := &Stack{kafkaAlias: "kafka-abc123", registryAlias: "schema-registry-abc123"}

	if err := stack.ConfigureCollector(context.Background(), loggerclient.New(server.URL)); err != nil {
		t.Fatal(err)
	}

	if got := posted["PUT /kafka/configuration bootstrapServers"]; got != "PLAINTEXT://kafka-abc123:29092" {
		t.Fatalf("the broker address was not configured, posted %v", posted)
	}
	if got := posted["PUT /schemaRegistry/configuration url"]; got != "http://schema-registry-abc123:8081" {
		t.Fatalf("the registry address was not configured, posted %v", posted)
	}
}

func TestConfigureCollectorReportsAFailedPost(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(server.Close)
	stack := &Stack{kafkaAlias: "kafka-abc123", registryAlias: "schema-registry-abc123"}

	err := stack.ConfigureCollector(context.Background(), loggerclient.New(server.URL))

	if err == nil || !strings.Contains(err.Error(), "500") {
		t.Fatalf("a Collector that refuses the broker address must fail the run, got %v", err)
	}
}

func TestStopWithNothingStartedDoesNothing(t *testing.T) {
	(&Stack{}).Stop()
}

func TestRunSuffixesAreUniqueAndEightCharacters(t *testing.T) {
	first, err := randomSuffix()
	if err != nil {
		t.Fatal(err)
	}
	second, err := randomSuffix()
	if err != nil {
		t.Fatal(err)
	}

	if len(first) != 8 || first == second {
		t.Fatalf("each run needs its own eight-character suffix, got %q and %q", first, second)
	}
}

func TestFreePortIsAListeningPortNumber(t *testing.T) {
	port, err := freePort()
	if err != nil {
		t.Fatal(err)
	}
	if port <= 0 || port > 65535 {
		t.Fatalf("freePort returned %d", port)
	}
}
