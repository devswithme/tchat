package kafka

import "github.com/IBM/sarama"

var (
	Addrs  = []string{"localhost:9092"}
	Topic  = "tchat"
	Config = func() *sarama.Config {
		config := sarama.NewConfig()
		config.Producer.Return.Successes = true

		return config
	}
)
