// Package franzgo records Kafka traffic for franz-go (github.com/twmb/franz-go/pkg/kgo) clients.
// franz-go has record hooks, so no wrapper is needed: add the Hook to the client with kgo.WithHooks.
//
// A consumed record is reported when the client returns it from PollFetches, which is before the
// application's handler runs. A produced record is reported once the broker has acknowledged it.
package franzgo

import (
	"context"
	"fmt"
	"os"
	"time"

	loggerclient "github.com/deployagram/deployagram-go/logger-client"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	protocolConsumer = "KAFKA Consumer"
	protocolProducer = "KAFKA Producer"
	reportTimeout    = 5 * time.Second
)

// Hook reports consumed and produced records to the Collector. It implements the kgo hooks.
type Hook struct {
	logger *loggerclient.Client
	app    string
}

// NewHook returns a hook that reports records for the application named app, for example "DontForget".
func NewHook(logger *loggerclient.Client, app string) *Hook {
	return &Hook{logger: logger, app: app}
}

// OnFetchRecordUnbuffered is called for each record the client hands to the application.
func (h *Hook) OnFetchRecordUnbuffered(r *kgo.Record, polled bool) {
	if !polled {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), reportTimeout)
	defer cancel()
	err := h.logger.KafkaConsumerRead(ctx, loggerclient.KafkaConsumerRead{
		NameOfConsumingApp: h.app,
		Protocol:           protocolConsumer,
		Topic:              r.Topic,
		Partition:          int(r.Partition),
		Offset:             r.Offset,
	})
	warnIfFailed("consumed", err)
}

// OnProduceRecordUnbuffered is called when a produce request completes. A failed produce is not reported.
func (h *Hook) OnProduceRecordUnbuffered(r *kgo.Record, err error) {
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), reportTimeout)
	defer cancel()
	reportErr := h.logger.KafkaProducerRecord(ctx, loggerclient.KafkaProducerRecord{
		NameOfProducingApp: h.app,
		Protocol:           protocolProducer,
		Topic:              r.Topic,
		Partition:          int(r.Partition),
		Offset:             r.Offset,
	})
	warnIfFailed("produced", reportErr)
}

// warnIfFailed says so on standard error: a failure to report must not fail the Kafka call.
func warnIfFailed(kind string, err error) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "deployagram: could not record a Kafka %s record: %v\n", kind, err)
	}
}
