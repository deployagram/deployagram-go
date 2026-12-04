// Package core holds the helpers a test needs once the environment is running: posting the
// Proxy's routing configuration. It mirrors the Node @deployagram/core package.
package core

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
)

// ProxyConfigError is returned when the Proxy rejects its configuration.
type ProxyConfigError struct {
	Status int
	Body   string
}

func (e *ProxyConfigError) Error() string {
	if e.Body == "" {
		return fmt.Sprintf("proxy rejected its configuration with HTTP %d", e.Status)
	}
	return fmt.Sprintf("proxy rejected its configuration with HTTP %d: %s", e.Status, e.Body)
}

// proxyTransport is captured when the package loads, for the same reason as the logger client's transport.
var proxyTransport = http.DefaultTransport

// PostProxyConfig sends the routing settings to the Proxy's /addNewConfigToProxy, as the Java
// DeployagramProxyConfigurer does. Keys look like "proxy.proxiedApps.Emailer/email".
func PostProxyConfig(ctx context.Context, proxyURL string, config map[string]string) error {
	data, err := json.Marshal(config)
	if err != nil {
		return err
	}
	url := strings.TrimRight(proxyURL, "/") + "/addNewConfigToProxy"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{Transport: proxyTransport}).Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		text, _ := io.ReadAll(resp.Body)
		return &ProxyConfigError{Status: resp.StatusCode, Body: string(text)}
	}
	return nil
}
