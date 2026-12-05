// Package kafkastack starts a Kafka broker and a Confluent Schema Registry on the Deployagram Docker
// network, with the Docker CLI, as the Ruby Deployagram::Kafka::Stack does. The Collector reaches
// them by their aliases on that network; the application reaches them on localhost.
// A run stops only the containers it started.
package kafkastack

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/deployagram/deployagram-go/environment"
	loggerclient "github.com/deployagram/deployagram-go/logger-client"
)

const (
	KafkaImage    = "confluentinc/cp-kafka:7.6.1"
	RegistryImage = "confluentinc/cp-schema-registry:7.6.1"

	internalKafkaPort = 29092
	registryPort      = 8081
	// clusterID is a fixed KRaft cluster id: 22 base64 characters.
	clusterID = "4L6g3nShT-eMCtK--X86sw"
	readyWait = 90 * time.Second
)

// Stack is a running broker and registry.
type Stack struct {
	// Bootstrap and RegistryURL are the addresses the application uses, on localhost.
	Bootstrap   string
	RegistryURL string

	kafkaAlias    string
	registryAlias string
	containers    []string
}

// Start starts a broker and a registry with aliases unique to this run, so a run never reaches
// another run's containers. It waits until each is ready.
func Start(ctx context.Context) (*Stack, error) {
	suffix, err := randomSuffix()
	if err != nil {
		return nil, err
	}
	kafkaHostPort, err := freePort()
	if err != nil {
		return nil, err
	}
	registryHostPort, err := freePort()
	if err != nil {
		return nil, err
	}
	s := &Stack{
		Bootstrap:     "localhost:" + strconv.Itoa(kafkaHostPort),
		RegistryURL:   "http://localhost:" + strconv.Itoa(registryHostPort),
		kafkaAlias:    "kafka-" + suffix,
		registryAlias: "schema-registry-" + suffix,
	}
	if err := ensureNetwork(ctx); err != nil {
		return nil, err
	}
	if err := s.startBroker(ctx, kafkaHostPort, "deployagram-demo-kafka-"+suffix); err != nil {
		s.Stop()
		return nil, err
	}
	if err := s.startRegistry(ctx, registryHostPort, "deployagram-demo-schema-registry-"+suffix); err != nil {
		s.Stop()
		return nil, err
	}
	return s, nil
}

// ConfigureCollector points the Collector at this stack. The Collector needs runtime configuration mode.
func (s *Stack) ConfigureCollector(ctx context.Context, logger *loggerclient.Client) error {
	if err := logger.ConfigureKafkaBroker(ctx, s.CollectorBootstrap()); err != nil {
		return err
	}
	return logger.ConfigureSchemaRegistry(ctx, s.CollectorRegistryURL())
}

// CollectorBootstrap is the broker's address on the Docker network, as the Collector uses it.
func (s *Stack) CollectorBootstrap() string {
	return fmt.Sprintf("PLAINTEXT://%s:%d", s.kafkaAlias, internalKafkaPort)
}

// CollectorRegistryURL is the registry's address on the Docker network.
func (s *Stack) CollectorRegistryURL() string {
	return fmt.Sprintf("http://%s:%d", s.registryAlias, registryPort)
}

// Stop removes the containers this stack started, registry first.
func (s *Stack) Stop() {
	for i := len(s.containers) - 1; i >= 0; i-- {
		_, _ = docker(context.Background(), "rm", "-f", s.containers[i])
	}
	s.containers = nil
}

func (s *Stack) startBroker(ctx context.Context, hostPort int, name string) error {
	env := map[string]string{
		"CLUSTER_ID":                                     clusterID,
		"KAFKA_NODE_ID":                                  "1",
		"KAFKA_PROCESS_ROLES":                            "broker,controller",
		"KAFKA_LISTENERS":                                fmt.Sprintf("INTERNAL://0.0.0.0:%d,EXTERNAL://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093", internalKafkaPort),
		"KAFKA_ADVERTISED_LISTENERS":                     fmt.Sprintf("INTERNAL://%s:%d,EXTERNAL://localhost:%d", s.kafkaAlias, internalKafkaPort, hostPort),
		"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":           "INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT",
		"KAFKA_CONTROLLER_LISTENER_NAMES":                "CONTROLLER",
		"KAFKA_CONTROLLER_QUORUM_VOTERS":                 "1@" + s.kafkaAlias + ":9093",
		"KAFKA_INTER_BROKER_LISTENER_NAME":               "INTERNAL",
		"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":         "1",
		"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
		"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR":            "1",
		"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS":         "0",
		"KAFKA_AUTO_CREATE_TOPICS_ENABLE":                "true",
	}
	id, err := s.run(ctx, name, KafkaImage, s.kafkaAlias, fmt.Sprintf("%d:9092", hostPort), env)
	if err != nil {
		return err
	}
	return waitForLog(ctx, id, "Kafka Server started")
}

func (s *Stack) startRegistry(ctx context.Context, hostPort int, name string) error {
	env := map[string]string{
		"SCHEMA_REGISTRY_HOST_NAME":                    s.registryAlias,
		"SCHEMA_REGISTRY_LISTENERS":                    fmt.Sprintf("http://0.0.0.0:%d", registryPort),
		"SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS": s.CollectorBootstrap(),
	}
	if _, err := s.run(ctx, name, RegistryImage, s.registryAlias, fmt.Sprintf("%d:%d", hostPort, registryPort), env); err != nil {
		return err
	}
	return waitForRegistry(ctx, s.RegistryURL, readyWait)
}

// run starts a detached container with its environment passed by name, so values stay off the
// command line.
func (s *Stack) run(ctx context.Context, name, image, alias, publish string, env map[string]string) (string, error) {
	args := []string{"run", "-d", "--network", environment.Network, "--network-alias", alias, "--name", name, "-p", publish}
	procEnv := append([]string(nil), os.Environ()...)
	for key, value := range env {
		args = append(args, "-e", key)
		procEnv = append(procEnv, key+"="+value)
	}
	args = append(args, image)
	// Only stdout is the container ID. Docker writes progress such as "Unable to find image ... locally"
	// to stderr, which must not be taken for the ID.
	out, err := dockerStdout(ctx, procEnv, args...)
	if err != nil {
		return "", err
	}
	id := strings.TrimSpace(out)
	s.containers = append(s.containers, id)
	return id, nil
}

func waitForLog(ctx context.Context, id, pattern string) error {
	deadline := time.Now().Add(readyWait)
	for time.Now().Before(deadline) {
		logs, _ := docker(ctx, "logs", id)
		if strings.Contains(logs, pattern) {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return fmt.Errorf("container %s was not ready within %s", id[:12], readyWait)
}

func waitForRegistry(ctx context.Context, baseURL string, timeout time.Duration) error {
	client := &http.Client{Timeout: 2 * time.Second}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := client.Get(baseURL + "/subjects")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return fmt.Errorf("the schema registry did not answer within %s", timeout)
}

func ensureNetwork(ctx context.Context) error {
	if _, err := docker(ctx, "network", "inspect", environment.Network); err == nil {
		return nil
	}
	_, err := docker(ctx, "network", "create", environment.Network)
	return err
}

func docker(ctx context.Context, args ...string) (string, error) {
	return dockerWithEnv(ctx, nil, args...)
}

// dockerStdout runs docker and returns only its standard output. Its standard error is reported on failure.
func dockerStdout(ctx context.Context, env []string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.Env = env
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return stdout.String(), fmt.Errorf("docker %s failed: %w: %s", args[0], err, stderr.String())
	}
	return stdout.String(), nil
}

// dockerWithEnv runs docker and returns its output, with standard error merged in. Container logs are read
// this way, because a container writes its log to standard error as well.
func dockerWithEnv(ctx context.Context, env []string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.Env = env
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Run(); err != nil {
		return out.String(), fmt.Errorf("docker %s failed: %w: %s", args[0], err, out.String())
	}
	return out.String(), nil
}

// freePort returns a port on this machine that is free now.
func freePort() (int, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer listener.Close()
	return listener.Addr().(*net.TCPAddr).Port, nil
}

func randomSuffix() (string, error) {
	raw := make([]byte, 4)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw), nil
}
