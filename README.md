# deployagram-go

Go libraries for instrumenting Go tests with Deployagram. Each package is its own Go module in this repository,
tagged on its own (for example `logger-client/v0.1.0`). The packages mirror the Java and Node packages.

| Module | Responsibility |
|---|---|
| [`api`](api) | The `Log` type |
| [`logger-client`](logger-client) | HTTP client for the Collector |
| [`core`](core) | Posts the Proxy's routing configuration; `Route` builds one routed call's settings |
| [`environment`](environment) | Finds or starts the Collector and Proxy, with the Docker CLI |
| [`gotest`](gotest) | `testing` helpers: `Main`, `MainWith`, and `Setup` (marks each test's end with `t.Cleanup`) |
| [`ginkgo`](ginkgo) | Ginkgo v2 adapter: `Instrument` (marks each spec's end in `AfterEach`) |
| [`httpmock`](httpmock) | Records calls answered by `jarcoal/httpmock`, which the Proxy cannot see |
| [`kafka-stack`](kafka-stack) | A Kafka broker and Schema Registry for test runs: `EnvironmentOptions`, `BeforeRun` and `Current` |
| [`kafka-franzgo`](kafka-franzgo) | Records franz-go consumed and produced records, with kgo hooks |
| [`kafka-kafkago`](kafka-kafkago) | Records segmentio/kafka-go consumed and produced messages, with wrappers |
| [`kafka-sarama`](kafka-sarama) | Records IBM/sarama produced messages (producer wrapper) and consumed messages (handler wrapper) |
| [`kafka-confluent`](kafka-confluent) | Records confluent-kafka-go produced and consumed messages (needs cgo and librdkafka) |
| [`gock`](gock) | Records calls answered by h2non/gock stubs |
| [`gomock`](gomock) | Records calls to a go.uber.org/mock (mockgen) mock, as the HTTP request and response |
| [`callrecorder`](callrecorder) | Records a test's own HTTP call to an app that is not routed through the Proxy |
| [`godog`](godog) | Godog (Cucumber for Go) adapter: marks each scenario and posts its routing |

## Build and test

Go 1.25 or later. The modules are joined by `go.work`:

```bash
for m in api logger-client core environment gotest ginkgo httpmock kafka-stack kafka-franzgo kafka-kafkago; do
  (cd "$m" && go vet ./... && go test ./...)
done
```

`go.work` joins the modules for local work. A module built on its own needs the `replace` lines in its `go.mod`.
Local development uses `go.work`, which lists every module. The demos in `DEMOS/go` still use `replace` lines to these paths until they are changed to the published v0.1.0 modules.

## Licence

The Deployagram proprietary licence, as in the Java, Node and Ruby packages. Each module has a copy in its
`LICENSE` file.
