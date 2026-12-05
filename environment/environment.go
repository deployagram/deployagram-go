// Package environment finds or starts the Deployagram Collector and HTTP Proxy. It follows the
// Ruby and Node packages: for each service, in order, (1) a URL from the options or environment,
// (2) a running container with the right image, (3) a new container. Containers are started with
// the Docker CLI, so this package needs no Docker library. A run stops only what it started.
package environment

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	loggerclient "github.com/deployagram/deployagram-go/logger-client"
)

const (
	// CollectorImage and ProxyImage are the owner's images in the private ECR registry.
	CollectorImage = "325701203566.dkr.ecr.eu-west-2.amazonaws.com/deployagram-docker:deployagram-collector-multi-latest"
	ProxyImage     = "325701203566.dkr.ecr.eu-west-2.amazonaws.com/deployagram-docker:http-diagramming-proxy-multi-latest"

	// Network is the Docker network shared by the Collector and Proxy.
	Network = "deployagram"

	privatePort   = "8080"
	loggerAlias   = "diagram-logger"
	proxyAlias    = "http-proxy"
	hostGatewayIP = "host-gateway"
	licenceFile   = ".deployagram"
)

// DefaultProxyConfig is placed in the Proxy when no routing is given. The Proxy refuses an empty
// configuration, so each setting needs at least one entry. Tests replace it with their own.
var DefaultProxyConfig = map[string]string{
	"proxy.namesOfSourceApps.dummy/dummy": "Dummy",
	"proxy.proxiedAppNames.dummy/dummy":   "Dummy",
	"proxy.proxiedApps.dummy/dummy":       "http://dummy",
}

// Options controls how the environment is found or started. The zero value uses the environment
// variables and the default images.
type Options struct {
	// LoggerURL and ProxyURL, when set, are used as they are. They must answer.
	LoggerURL string
	ProxyURL  string
	// LoggerImage and ProxyImage override the default images.
	LoggerImage string
	ProxyImage  string
	// LoggerEnvironment is added to a Collector this run starts. A Kafka run needs
	// KAFKA_BROKER_LOCATION_MODE and SCHEMA_REGISTRY_LOCATION_MODE set to RUNTIME.
	LoggerEnvironment map[string]string
	// NoProxy skips the Proxy for runs that have no HTTP traffic to route.
	NoProxy bool
	// Dir is where the .deployagram licence file is read from. Defaults to the working directory.
	Dir string
	// ReadyTimeout bounds each wait for a service to answer. Defaults to 60 seconds.
	ReadyTimeout time.Duration
	// Getenv reads settings. Defaults to os.Getenv.
	Getenv func(string) string
	// Output receives the Proxy's own output. Defaults to standard error.
	Output func(line string)
}

// Environment is the running Collector and Proxy for one test run.
type Environment struct {
	Logger *loggerclient.Client
	// LoggerURL and ProxyURL are the addresses on this machine.
	LoggerURL string
	ProxyURL  string

	started []string // container IDs this run started, in start order
}

// Start finds or starts the Collector and the Proxy.
func Start(ctx context.Context, opts Options) (*Environment, error) {
	getenv := opts.Getenv
	if getenv == nil {
		getenv = os.Getenv
	}
	timeout := opts.ReadyTimeout
	if timeout == 0 {
		timeout = 60 * time.Second
	}
	env := &Environment{}

	collector, err := env.resolveCollector(ctx, opts, getenv, timeout)
	if err != nil {
		env.Stop()
		return nil, err
	}
	env.LoggerURL = collector.url
	env.Logger = loggerclient.New(collector.url)

	if opts.NoProxy {
		return env, nil
	}
	proxyURL, err := env.resolveProxy(ctx, opts, getenv, timeout, collector)
	if err != nil {
		env.Stop()
		return nil, err
	}
	env.ProxyURL = proxyURL
	return env, nil
}

// Stop removes the containers this run started, last started first. Containers found running
// are left alone.
func (e *Environment) Stop() {
	for i := len(e.started) - 1; i >= 0; i-- {
		_, _ = docker(context.Background(), nil, "rm", "-f", e.started[i])
	}
	e.started = nil
}

// address is a service as the other containers reach it: host and port on the Docker network,
// and the URL on this machine.
type address struct {
	url  string
	host string
	port string
}

func (e *Environment) resolveCollector(ctx context.Context, opts Options, getenv func(string) string, timeout time.Duration) (address, error) {
	image := orDefault(opts.LoggerImage, CollectorImage)
	if rawURL := orDefault(opts.LoggerURL, getenv("DEPLOYAGRAM_LOGGER_URL")); rawURL != "" {
		if err := waitUntilReachable(ctx, rawURL, timeout); err != nil {
			return address{}, fmt.Errorf("collector URL did not answer: %w", err)
		}
		// A URL-configured Collector is on the host, so containers reach it through the host gateway.
		parsed, err := url.Parse(rawURL)
		if err != nil {
			return address{}, err
		}
		return address{url: rawURL, host: "host.docker.internal", port: parsed.Port()}, nil
	}
	if id, rawURL, ok := findRunning(ctx, image); ok {
		if err := waitUntilReachable(ctx, rawURL, timeout); err != nil {
			return address{}, fmt.Errorf("collector container %s did not answer: %w", id, err)
		}
		return address{url: rawURL, host: id[:12], port: privatePort}, nil
	}
	licence, key, err := licenceSettings(opts, getenv)
	if err != nil {
		return address{}, err
	}
	settings := map[string]string{
		"DEPLOYAGRAM_LICENSE":        licence,
		"DEPLOYAGRAM_LICENSE_KEY":    key,
		"DEPLOYAGRAM_CLIENT_ID":      getenv("DEPLOYAGRAM_CLIENT_ID"),
		"DEPLOYAGRAM_CLOUD_USERNAME": getenv("DEPLOYAGRAM_CLOUD_USERNAME"),
		"DEPLOYAGRAM_CLOUD_PASSWORD": getenv("DEPLOYAGRAM_CLOUD_PASSWORD"),
	}
	for name, value := range opts.LoggerEnvironment {
		settings[name] = value
	}
	id, err := e.runContainer(ctx, image, loggerAlias, settings, nil)
	if err != nil {
		return address{}, err
	}
	rawURL, err := publishedURL(ctx, id)
	if err != nil {
		return address{}, err
	}
	if err := waitUntilReachable(ctx, rawURL, timeout); err != nil {
		return address{}, fmt.Errorf("started collector did not answer: %w", err)
	}
	return address{url: rawURL, host: loggerAlias, port: privatePort}, nil
}

func (e *Environment) resolveProxy(ctx context.Context, opts Options, getenv func(string) string, timeout time.Duration, collector address) (string, error) {
	image := orDefault(opts.ProxyImage, ProxyImage)
	if rawURL := orDefault(opts.ProxyURL, getenv("DEPLOYAGRAM_PROXY_URL")); rawURL != "" {
		if err := waitUntilReachable(ctx, rawURL, timeout); err != nil {
			return "", fmt.Errorf("proxy URL did not answer: %w", err)
		}
		return rawURL, nil
	}
	candidates, err := runningContainers(ctx, image)
	if err != nil {
		return "", err
	}
	if reuse, ok := chooseRunningProxy(candidates); ok {
		if err := waitUntilReachable(ctx, reuse.url, timeout); err != nil {
			return "", fmt.Errorf("proxy container did not answer: %w", err)
		}
		return reuse.url, nil
	}
	if len(candidates) > 1 {
		fmt.Fprintf(os.Stderr, "deployagram: %d Proxy containers are running, so this run starts its own\n", len(candidates))
	}
	licence, key, err := licenceSettings(opts, getenv)
	if err != nil {
		return "", err
	}
	settings := map[string]string{
		"DEPLOYAGRAM_LICENSE":     licence,
		"DEPLOYAGRAM_LICENSE_KEY": key,
		"diagramLoggerHost":       collector.host,
		"diagramLoggerPort":       collector.port,
	}
	for k, v := range DefaultProxyConfig {
		settings[k] = v
	}
	extra := []string{
		"--add-host", "host.docker.internal:" + hostGatewayIP,
		"-e", fmt.Sprintf(`quarkus.rest-client."com.github.muirandy.proxy.SimpleLoggerClient".url=http://%s:%s`, collector.host, collector.port),
	}
	id, err := e.runContainer(ctx, image, proxyAlias, settings, extra)
	if err != nil {
		return "", err
	}
	rawURL, err := publishedURL(ctx, id)
	if err != nil {
		return "", err
	}
	if err := waitUntilReachable(ctx, rawURL, timeout); err != nil {
		return "", fmt.Errorf("started proxy did not answer: %w", err)
	}
	e.streamOutput(id, opts.Output)
	return rawURL, nil
}

// runContainer starts a detached container on the shared network. Each setting is passed with
// -e NAME, and its value comes from the process environment, so secrets stay off the command line.
func (e *Environment) runContainer(ctx context.Context, image, alias string, settings map[string]string, extra []string) (string, error) {
	if err := ensureNetwork(ctx); err != nil {
		return "", err
	}
	args := []string{"run", "-d", "--network", Network, "--network-alias", alias, "-p", privatePort}
	args = append(args, extra...)
	env := os.Environ()
	for name, value := range settings {
		args = append(args, "-e", name)
		env = append(env, name+"="+value)
	}
	args = append(args, image)
	out, err := docker(ctx, env, args...)
	if err != nil {
		return "", err
	}
	id := strings.TrimSpace(out)
	e.started = append(e.started, id)
	return id, nil
}

// streamOutput copies the container's logs to output in the background, as the Java and Node
// modules show the Proxy's output in the test run.
func (e *Environment) streamOutput(id string, output func(string)) {
	if output == nil {
		output = func(line string) { fmt.Fprintln(os.Stderr, "[deployagram-proxy] "+line) }
	}
	cmd := exec.Command("docker", "logs", "-f", id)
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		return
	}
	if err := cmd.Start(); err != nil {
		return
	}
	go func() {
		scanner := bufio.NewScanner(pipe)
		for scanner.Scan() {
			output(scanner.Text())
		}
		_ = cmd.Wait()
	}()
}

func licenceSettings(opts Options, getenv func(string) string) (string, string, error) {
	key := getenv("DEPLOYAGRAM_LICENSE_KEY")
	if key == "" {
		return "", "", fmt.Errorf("DEPLOYAGRAM_LICENSE_KEY is not set")
	}
	if licence := getenv("DEPLOYAGRAM_LICENSE"); licence != "" {
		return licence, key, nil
	}
	path, err := locateLicenceFile(opts.Dir)
	if err != nil {
		return "", "", err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", "", fmt.Errorf("could not read %s: %w", path, err)
	}
	return string(data), key, nil
}

// locateLicenceFile returns the .deployagram file in dir. With no dir, it looks in the working
// directory and then in each parent, so tests run from a sub-package still find it.
func locateLicenceFile(dir string) (string, error) {
	if dir != "" {
		path := filepath.Join(dir, licenceFile)
		if _, err := os.Stat(path); err != nil {
			return "", fmt.Errorf("no Deployagram licence: set DEPLOYAGRAM_LICENSE or create %s in %s", licenceFile, dir)
		}
		return path, nil
	}
	current, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		path := filepath.Join(current, licenceFile)
		if _, err := os.Stat(path); err == nil {
			return path, nil
		}
		parent := filepath.Dir(current)
		if parent == current {
			return "", fmt.Errorf("no Deployagram licence: set DEPLOYAGRAM_LICENSE or create %s", licenceFile)
		}
		current = parent
	}
}

func ensureNetwork(ctx context.Context) error {
	if _, err := docker(ctx, nil, "network", "inspect", Network); err == nil {
		return nil
	}
	_, err := docker(ctx, nil, "network", "create", Network)
	return err
}

// runningContainer is a running container whose image matched, and its address on this machine.
type runningContainer struct {
	id  string
	url string
}

// chooseRunningProxy reuses a Proxy only when exactly one is running. With none, or several, the caller
// starts its own: several could each point at a different Collector, so none can be trusted.
func chooseRunningProxy(candidates []runningContainer) (runningContainer, bool) {
	if len(candidates) != 1 {
		return runningContainer{}, false
	}
	return candidates[0], true
}

// runningContainers returns every running container whose image starts with image and that publishes its
// private port. A container that does not publish the port cannot be reached, so it is left out.
func runningContainers(ctx context.Context, image string) ([]runningContainer, error) {
	out, err := docker(ctx, nil, "ps", "--format", "{{.ID}} {{.Image}}")
	if err != nil {
		return nil, err
	}
	var found []runningContainer
	for _, line := range strings.Split(out, "\n") {
		id, runningImage, ok := strings.Cut(strings.TrimSpace(line), " ")
		if !ok || !strings.HasPrefix(runningImage, image) {
			continue
		}
		if url, err := publishedURL(ctx, id); err == nil {
			found = append(found, runningContainer{id: id, url: url})
		}
	}
	return found, nil
}

// findRunning returns the first running container whose image starts with image.
func findRunning(ctx context.Context, image string) (string, string, bool) {
	out, err := docker(ctx, nil, "ps", "--format", "{{.ID}} {{.Image}}")
	if err != nil {
		return "", "", false
	}
	for _, line := range strings.Split(out, "\n") {
		id, runningImage, ok := strings.Cut(strings.TrimSpace(line), " ")
		if !ok || !strings.HasPrefix(runningImage, image) {
			continue
		}
		if url, err := publishedURL(ctx, id); err == nil {
			return id, url, true
		}
	}
	return "", "", false
}

// publishedURL returns the address on this machine of the container's private port.
func publishedURL(ctx context.Context, id string) (string, error) {
	out, err := docker(ctx, nil, "port", id, privatePort)
	if err != nil {
		return "", err
	}
	line := strings.TrimSpace(strings.Split(out, "\n")[0])
	port := line[strings.LastIndex(line, ":")+1:]
	return "http://localhost:" + port, nil
}

func waitUntilReachable(ctx context.Context, url string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	client := &http.Client{Timeout: time.Second}
	for {
		resp, err := client.Get(url)
		if err == nil {
			resp.Body.Close()
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s: %w", url, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

func docker(ctx context.Context, env []string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "docker", args...)
	if env != nil {
		cmd.Env = env
	}
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Run(); err != nil {
		return out.String(), fmt.Errorf("docker %s failed: %w: %s", args[0], err, out.String())
	}
	return out.String(), nil
}

func orDefault(value, fallback string) string {
	if value != "" {
		return value
	}
	return fallback
}
