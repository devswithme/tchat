package kafka

import (
	"github.com/IBM/sarama"
)

type Producer interface {
	Send(message string) error
	Close() error
}

type producer struct {
	client sarama.SyncProducer
	topic  string
}

func NewProducer(client sarama.SyncProducer, topic string) Producer {
	return &producer{
		client: client,
		topic:  topic,
	}
}

func (p *producer) Send(message string) error {
	msg := &sarama.ProducerMessage{
		Topic: p.topic,
		Value: sarama.StringEncoder(message),
	}

	_, _, err := p.client.SendMessage(msg)

	return err
}

func (p *producer) Close() error {
	return p.client.Close()
}
