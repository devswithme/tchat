package main

import (
	"bufio"
	"fmt"
	"os"
	"strings"
	"tchat/kafka"
	"time"

	"github.com/IBM/sarama"
)

func main() {
	var username string
	if len(os.Args) > 1 {
		username = os.Args[1]
	} else {
		username = "anon"
	}

	fmt.Printf("👤 Username: %s\n", username)
	fmt.Println("Ketik pesan (Ctrl+C untuk keluar):")

	producer_client, err := sarama.NewSyncProducer(kafka.Addrs, kafka.Config())

	if err != nil {
		panic(err)
	}

	consumer_client, err := sarama.NewConsumer(kafka.Addrs, kafka.Config())

	if err != nil {
		panic(err)
	}

	producer := kafka.NewProducer(producer_client, kafka.Topic)
	consumer := kafka.NewConsumer(consumer_client, kafka.Topic)

	go consumer.Start(func(message string) {
		fmt.Println(message)
	})

	defer producer.Close()
	defer consumer.Close()

	reader := bufio.NewReader(os.Stdin)
	for {
		text, _ := reader.ReadString('\n')
		text = strings.TrimSpace(text)

		message := fmt.Sprintf("[%s] %s: %s",
			time.Now().Format("15:04:05"),
			username,
			text,
		)

		producer.Send(message)
	}
}
