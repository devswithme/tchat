package main

import (
	"bufio"
	"fmt"
	"os"
	"strings"
	"tchat/kafka"
	"time"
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

	producer := kafka.NewProducer(kafka.Addrs, kafka.Topic, kafka.Config())
	consumer := kafka.NewConsumer(kafka.Addrs, kafka.Topic, kafka.Config())

	go consumer.Start(func(message string) {
		fmt.Println(message)
	})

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
