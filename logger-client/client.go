// Package loggerclient is the HTTP client for the Deployagram Collector. It mirrors the Java
// DiagramLoggerClient and the Node @deployagram/logger-client package. Non-2xx responses are
// returned as a *CollectorError; the Java client ignores them.
package loggerclient

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/deployagram/deployagram-go/api"
)

// ConfigureSchemaRegistry sets the registry the Collector decodes records with:
// PUT /schemaRegistry/configuration. Needs the Collector in runtime configuration mode.
func (c *Client) ConfigureSchemaRegistry(ctx context.Context, url string) error {
	return c.send(ctx, http.MethodPut, "/schemaRegistry/configuration", map[string]string{"url": url})
}

// KafkaConsumerRead tells the Collector a record was consumed. Only the coordinates are sent: the
// Collector reads the key and value from the broker itself.
type KafkaConsumerRead struct {
	NameOfConsumingApp string `json:"nameOfConsumingApp"`
	Protocol           string `json:"protocol"`
	Topic              string `json:"topic"`
	Partition          int    `json:"partition"`
	Offset             int64  `json:"offset"`
}

// KafkaProducerRecord tells the Collector a record was produced and acknowledged.
type KafkaProducerRecord struct {
	NameOfProducingApp string `json:"nameOfProducingApp"`
	Protocol           string `json:"protocol"`
	Topic              string `json:"topic"`
	Partition          int    `json:"partition"`
	Offset             int64  `json:"offset"`
}

// CollectorError is returned when the Collector answers with a non-2xx status.
type CollectorError struct {
	Method string
	Path   string
	Status int
	Body   string
}

func (e *CollectorError) Error() string {
	return fmt.Sprintf("collector %s %s answered HTTP %d: %s", e.Method, e.Path, e.Status, e.Body)
}

// collectorTransport is the transport the Collector is called through. It is captured when the package loads,
// before a test double such as httpmock or gock replaces http.DefaultTransport, so a test double never intercepts
// the Collector's own calls. (A double that observes its calls would otherwise call the Collector recursively.)
var collectorTransport = http.DefaultTransport

// Client talks to one Collector.
type Client struct {
	baseURL string
	http    *http.Client
}

// New returns a client for the Collector at baseURL, for example "http://localhost:1152".
func New(baseURL string) *Client {
	return &Client{baseURL: strings.TrimRight(baseURL, "/"), http: &http.Client{Transport: collectorTransport}}
}

// Log stores one interaction: POST /log.
func (c *Client) Log(ctx context.Context, entry api.Log) error {
	return c.send(ctx, http.MethodPost, "/log", entry)
}

// MarkEnd closes the current sequence diagram: POST /log/markEnd/{id}.
func (c *Client) MarkEnd(ctx context.Context, sequenceDiagramID string) error {
	return c.send(ctx, http.MethodPost, "/log/markEnd/"+url.PathEscape(sequenceDiagramID), nil)
}

// FlushToCloud ends a test run and, when a Central Logger is configured, flushes it:
// POST /run/markTestRunEnd/{containerID}/{testRunID}.
func (c *Client) FlushToCloud(ctx context.Context, containerID, testRunID string) error {
	path := "/run/markTestRunEnd/" + url.PathEscape(containerID) + "/" + url.PathEscape(testRunID)
	return c.send(ctx, http.MethodPost, path, nil)
}

// ConfigureKafkaBroker sets the broker the Collector reads records from: PUT /kafka/configuration.
func (c *Client) ConfigureKafkaBroker(ctx context.Context, bootstrapServers string) error {
	return c.send(ctx, http.MethodPut, "/kafka/configuration", map[string]string{"bootstrapServers": bootstrapServers})
}

// KafkaConsumerRead reports a consumed record: POST /kafka/consumer.
func (c *Client) KafkaConsumerRead(ctx context.Context, read KafkaConsumerRead) error {
	return c.send(ctx, http.MethodPost, "/kafka/consumer", read)
}

// KafkaProducerRecord reports a produced record: POST /kafka/producer.
func (c *Client) KafkaProducerRecord(ctx context.Context, record KafkaProducerRecord) error {
	return c.send(ctx, http.MethodPost, "/kafka/producer", record)
}

func (c *Client) send(ctx context.Context, method, path string, body any) error {
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	text, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return &CollectorError{Method: method, Path: path, Status: resp.StatusCode, Body: string(text)}
	}
	return nil
}
