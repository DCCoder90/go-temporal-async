package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/IBM/sarama"
)

const (
	RequestTopic  = "kafka-request"
	ResponseTopic = "kafka-response"
	KafkaBroker   = "localhost:55092"
)

type KafkaMessage struct {
	CorrelationID string `json:"correlation_id"`
	Payload       string `json:"payload"`
	TaskToken     string `json:"task_token,omitempty"`
}

func main() {
	log.Println("Starting Kafka Responder...")
	log.Println("This program will consume messages from the request topic and allow you to send responses.")

	// Create consumer config
	config := sarama.NewConfig()
	config.Consumer.Return.Errors = true
	config.Consumer.Offsets.Initial = sarama.OffsetNewest

	// Create consumer
	consumer, err := sarama.NewConsumer([]string{KafkaBroker}, config)
	if err != nil {
		log.Fatalf("Failed to create consumer: %v", err)
	}
	defer consumer.Close()

	// Create producer config
	producerConfig := sarama.NewConfig()
	producerConfig.Producer.Return.Successes = true
	producerConfig.Producer.RequiredAcks = sarama.WaitForAll

	// Create producer
	producer, err := sarama.NewSyncProducer([]string{KafkaBroker}, producerConfig)
	if err != nil {
		log.Fatalf("Failed to create producer: %v", err)
	}
	defer producer.Close()

	// Consume from request topic
	partitionConsumer, err := consumer.ConsumePartition(RequestTopic, 0, sarama.OffsetNewest)
	if err != nil {
		log.Fatalf("Failed to consume partition: %v", err)
	}
	defer partitionConsumer.Close()

	// Handle signals for graceful shutdown
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)

	log.Println("Waiting for messages on", RequestTopic, "topic...")
	log.Println("Press Ctrl+C to exit")
	fmt.Println()

	reader := bufio.NewReader(os.Stdin)

	for {
		select {
		case <-signals:
			log.Println("Shutting down...")
			return
		case err := <-partitionConsumer.Errors():
			log.Printf("Consumer error: %v", err)
		case msg := <-partitionConsumer.Messages():
			var requestMsg KafkaMessage
			if err := json.Unmarshal(msg.Value, &requestMsg); err != nil {
				log.Printf("Failed to unmarshal message: %v", err)
				continue
			}

			fmt.Println("========================================")
			fmt.Printf("Received message:\n")
			fmt.Printf("  Correlation ID: %s\n", requestMsg.CorrelationID)
			fmt.Printf("  Payload: %s\n", requestMsg.Payload)
			fmt.Println("========================================")
			fmt.Print("Enter your response (or 'skip' to ignore): ")

			response, err := reader.ReadString('\n')
			if err != nil {
				log.Printf("Failed to read input: %v", err)
				continue
			}

			response = strings.TrimSpace(response)
			if response == "skip" {
				log.Println("Skipping message...")
				continue
			}

			// Create response message - preserve Token for async completion
			responseMsg := KafkaMessage{
				CorrelationID: requestMsg.CorrelationID,
				Payload:       response,
				TaskToken:     requestMsg.TaskToken, // Pass through for completer
			}

			msgBytes, err := json.Marshal(responseMsg)
			if err != nil {
				log.Printf("Failed to marshal response: %v", err)
				continue
			}

			// Send response
			_, _, err = producer.SendMessage(&sarama.ProducerMessage{
				Topic: ResponseTopic,
				Key:   sarama.StringEncoder(requestMsg.CorrelationID),
				Value: sarama.ByteEncoder(msgBytes),
			})
			if err != nil {
				log.Printf("Failed to send response: %v", err)
				continue
			}

			log.Printf("Response sent successfully with correlation ID: %s\n", requestMsg.CorrelationID)
			fmt.Println()
		}
	}
}
