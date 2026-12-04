// Package kafkasarama records Kafka traffic for IBM/sarama clients. Sarama has no record hooks, so this
// package wraps the producer's SendMessage and the consumer group's handler.
//
// A consumed message is reported as it is handed to the handler, before the handler runs. A produced
// message is reported once the broker has acknowledged it, with the partition and offset sarama returns.
package kafkasarama

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/IBM/sarama"
	loggerclient "github.com/deployagram/deployagram-go/logger-client"
)

const (
	protocolConsumer = "KAFKA Consumer"
	protocolProducer = "KAFKA Producer"
	reportTimeout    = 5 * time.Second
)

// Producer is a sarama.SyncProducer that reports each acknowledged message.
type Producer struct {
	sarama.SyncProducer
	logger *loggerclient.Client
	app    string
}

// NewProducer wraps inner. The app is the producing application's name, for example "BookOverflow".
func NewProducer(inner sarama.SyncProducer, logger *loggerclient.Client, app string) *Producer {
	return &Producer{SyncProducer: inner, logger: logger, app: app}
}

// SendMessage sends the message, then reports it if the broker acknowledged it.
func (p *Producer) SendMessage(msg *sarama.ProducerMessage) (int32, int64, error) {
	partition, offset, err := p.SyncProducer.SendMessage(msg)
	if err != nil {
		return partition, offset, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), reportTimeout)
	defer cancel()
	warnIfFailed("produced", p.logger.KafkaProducerRecord(ctx, loggerclient.KafkaProducerRecord{
		NameOfProducingApp: p.app,
		Protocol:           protocolProducer,
		Topic:              msg.Topic,
		Partition:          int(partition),
		Offset:             offset,
	}))
	return partition, offset, nil
}

// Handler wraps a sarama.ConsumerGroupHandler so each message is reported before the inner handler sees it.
type Handler struct {
	sarama.ConsumerGroupHandler
	logger *loggerclient.Client
	app    string
}

// NewHandler wraps inner. The app is the consuming application's name, for example "DontForget".
func NewHandler(inner sarama.ConsumerGroupHandler, logger *loggerclient.Client, app string) *Handler {
	return &Handler{ConsumerGroupHandler: inner, logger: logger, app: app}
}

// ConsumeClaim hands the inner handler a claim whose messages are reported as they are read.
func (h *Handler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	return h.ConsumerGroupHandler.ConsumeClaim(session, &reportingClaim{ConsumerGroupClaim: claim, handler: h})
}

type reportingClaim struct {
	sarama.ConsumerGroupClaim
	handler *Handler
}

// Messages returns a channel that reports each message before passing it on.
func (c *reportingClaim) Messages() <-chan *sarama.ConsumerMessage {
	out := make(chan *sarama.ConsumerMessage)
	go func() {
		defer close(out)
		for msg := range c.ConsumerGroupClaim.Messages() {
			c.handler.report(msg)
			out <- msg
		}
	}()
	return out
}

func (h *Handler) report(msg *sarama.ConsumerMessage) {
	ctx, cancel := context.WithTimeout(context.Background(), reportTimeout)
	defer cancel()
	warnIfFailed("consumed", h.logger.KafkaConsumerRead(ctx, loggerclient.KafkaConsumerRead{
		NameOfConsumingApp: h.app,
		Protocol:           protocolConsumer,
		Topic:              msg.Topic,
		Partition:          int(msg.Partition),
		Offset:             msg.Offset,
	}))
}

func warnIfFailed(kind string, err error) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "deployagram: could not record a Kafka %s record: %v\n", kind, err)
	}
}
