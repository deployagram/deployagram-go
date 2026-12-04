package kafkago

import (
	"time"

	"github.com/segmentio/kafka-go"
)

func newUnreachableWriter() *kafka.Writer {
	return &kafka.Writer{
		Addr:         kafka.TCP("127.0.0.1:1"),
		Topic:        "unreachable",
		BatchTimeout: 10 * time.Millisecond,
		MaxAttempts:  1,
	}
}

func newMessage() kafka.Message {
	return kafka.Message{Value: []byte("x")}
}
