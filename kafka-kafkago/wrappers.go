// Package kafkago records Kafka traffic for segmentio/kafka-go clients. kafka-go has no
// interceptor API, so these wrap its Reader and Writer.
//
// A consumed message is reported before ReadMessage returns it, so before the handler runs.
// A produced message is reported after WriteMessages succeeds, using the offset kafka-go sets on
// each message.
package kafkago

import (
	"context"
	"fmt"
	"os"
	"time"

	loggerclient "github.com/deployagram/deployagram-go/logger-client"
	"github.com/segmentio/kafka-go"
)

const (
	protocolConsumer = "KAFKA Consumer"
	protocolProducer = "KAFKA Producer"
	reportTimeout    = 5 * time.Second
)

// Reader is a kafka.Reader that reports each consumed message.
type Reader struct {
	*kafka.Reader
	logger *loggerclient.Client
	app    string
}

// NewReader wraps r. The app is the consuming application's name, for example "DontForget".
func NewReader(r *kafka.Reader, logger *loggerclient.Client, app string) *Reader {
	return &Reader{Reader: r, logger: logger, app: app}
}

// ReadMessage reads the next message, and reports it before returning it.
func (r *Reader) ReadMessage(ctx context.Context) (kafka.Message, error) {
	msg, err := r.Reader.ReadMessage(ctx)
	if err != nil {
		return msg, err
	}
	reportCtx, cancel := context.WithTimeout(context.Background(), reportTimeout)
	defer cancel()
	warnIfFailed("consumed", r.logger.KafkaConsumerRead(reportCtx, loggerclient.KafkaConsumerRead{
		NameOfConsumingApp: r.app,
		Protocol:           protocolConsumer,
		Topic:              msg.Topic,
		Partition:          msg.Partition,
		Offset:             msg.Offset,
	}))
	return msg, nil
}

// Writer is a kafka.Writer that reports each acknowledged message.
type Writer struct {
	*kafka.Writer
	logger *loggerclient.Client
	app    string
}

// NewWriter wraps w. The app is the producing application's name, for example "BookOverflow".
func NewWriter(w *kafka.Writer, logger *loggerclient.Client, app string) *Writer {
	return &Writer{Writer: w, logger: logger, app: app}
}

// WriteMessages writes the messages, then reports each one the broker acknowledged.
func (w *Writer) WriteMessages(ctx context.Context, msgs ...kafka.Message) error {
	if err := w.Writer.WriteMessages(ctx, msgs...); err != nil {
		return err
	}
	for _, msg := range msgs {
		topic := msg.Topic
		if topic == "" {
			topic = w.Writer.Topic
		}
		reportCtx, cancel := context.WithTimeout(context.Background(), reportTimeout)
		warnIfFailed("produced", w.logger.KafkaProducerRecord(reportCtx, loggerclient.KafkaProducerRecord{
			NameOfProducingApp: w.app,
			Protocol:           protocolProducer,
			Topic:              topic,
			Partition:          msg.Partition,
			Offset:             msg.Offset,
		}))
		cancel()
	}
	return nil
}

func warnIfFailed(kind string, err error) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "deployagram: could not record a Kafka %s record: %v\n", kind, err)
	}
}
