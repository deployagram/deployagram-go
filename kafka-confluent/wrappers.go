// Package kafkaconfluent records Kafka traffic for confluent-kafka-go clients. The client has no
// interceptor API, so these types wrap its Producer and Consumer. confluent-kafka-go needs cgo and librdkafka.
//
// A consumed message is reported before ReadMessage returns it, so before the handler runs. A produced
// message is reported once the broker has acknowledged it, with the partition and offset from the delivery
// report.
package kafkaconfluent

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	loggerclient "github.com/deployagram/deployagram-go/logger-client"
)

const (
	protocolConsumer = "KAFKA Consumer"
	protocolProducer = "KAFKA Producer"
	reportTimeout    = 5 * time.Second
)

// Producer is a confluent Producer that reports each acknowledged message in ProduceSync.
type Producer struct {
	*kafka.Producer
	logger *loggerclient.Client
	app    string
}

// NewProducer wraps p. The app is the producing application's name, for example "BookOverflow".
func NewProducer(p *kafka.Producer, logger *loggerclient.Client, app string) *Producer {
	return &Producer{Producer: p, logger: logger, app: app}
}

// ProduceSync produces the message and waits for its delivery report. A failed delivery is returned, not reported.
func (p *Producer) ProduceSync(msg *kafka.Message) error {
	delivery := make(chan kafka.Event, 1)
	if err := p.Producer.Produce(msg, delivery); err != nil {
		return err
	}
	event := <-delivery
	sent, ok := event.(*kafka.Message)
	if !ok {
		return fmt.Errorf("unexpected delivery event %T", event)
	}
	if sent.TopicPartition.Error != nil {
		return sent.TopicPartition.Error
	}
	ctx, cancel := context.WithTimeout(context.Background(), reportTimeout)
	defer cancel()
	warnIfFailed("produced", p.logger.KafkaProducerRecord(ctx, loggerclient.KafkaProducerRecord{
		NameOfProducingApp: p.app,
		Protocol:           protocolProducer,
		Topic:              *sent.TopicPartition.Topic,
		Partition:          int(sent.TopicPartition.Partition),
		Offset:             int64(sent.TopicPartition.Offset),
	}))
	return nil
}

// Consumer is a confluent Consumer that reports each message ReadMessage returns.
type Consumer struct {
	*kafka.Consumer
	logger *loggerclient.Client
	app    string
}

// NewConsumer wraps c. The app is the consuming application's name, for example "DontForget".
func NewConsumer(c *kafka.Consumer, logger *loggerclient.Client, app string) *Consumer {
	return &Consumer{Consumer: c, logger: logger, app: app}
}

// ReadMessage reads the next message, reports it, and returns it.
func (c *Consumer) ReadMessage(timeout time.Duration) (*kafka.Message, error) {
	msg, err := c.Consumer.ReadMessage(timeout)
	if err != nil {
		return msg, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), reportTimeout)
	defer cancel()
	warnIfFailed("consumed", c.logger.KafkaConsumerRead(ctx, loggerclient.KafkaConsumerRead{
		NameOfConsumingApp: c.app,
		Protocol:           protocolConsumer,
		Topic:              *msg.TopicPartition.Topic,
		Partition:          int(msg.TopicPartition.Partition),
		Offset:             int64(msg.TopicPartition.Offset),
	}))
	return msg, nil
}

func warnIfFailed(kind string, err error) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "deployagram: could not record a Kafka %s record: %v\n", kind, err)
	}
}
