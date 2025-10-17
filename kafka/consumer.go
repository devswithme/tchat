package kafka

import "github.com/IBM/sarama"

type Consumer interface {
	Start(handler func(string))
	Close() error
}

type consumer struct {
	client sarama.Consumer
	topic  string
}

func NewConsumer(client sarama.Consumer, topic string) Consumer {
	return &consumer{
		client: client,
		topic:  topic,
	}
}

func (c *consumer) Start(handler func(message string)) {
	part, err := c.client.ConsumePartition(c.topic, 0, sarama.OffsetNewest)

	if err != nil {
		panic(err)
	}

	defer part.Close()

	for msg := range part.Messages() {
		handler(string(msg.Value))
	}
}

func (c *consumer) Close() error {
	return c.client.Close()
}
