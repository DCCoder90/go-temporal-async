package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/IBM/sarama"
	"go.temporal.io/sdk/client"
)

const (
	ResponseTopic  = "kafka-response"
	KafkaBroker    = "localhost:55092"
	TemporalServer = "localhost:5533"
)

type KafkaMessage struct {
	CorrelationID string `json:"correlation_id"`
	Payload       string `json:"payload"`
	TaskToken     string `json:"task_token,omitempty"`
}

func main() {
	log.Println("Starting Activity Completer Service...")

	temporalClient, err := client.Dial(client.Options{
		HostPort: TemporalServer,
	})
	if err != nil {
		log.Fatalf("Failed to create Temporal client: %v", err)
	}
	defer temporalClient.Close()

	config := sarama.NewConfig()
	config.Consumer.Return.Errors = true
	config.Consumer.Offsets.Initial = sarama.OffsetNewest

	consumer, err := sarama.NewConsumer([]string{KafkaBroker}, config)
	if err != nil {
		log.Fatalf("Failed to create Kafka consumer: %v", err)
	}
	defer consumer.Close()

	// Consume from response topic
	partitionConsumer, err := consumer.ConsumePartition(ResponseTopic, 0, sarama.OffsetNewest)
	if err != nil {
		log.Fatalf("Failed to consume: %v", err)
	}
	defer partitionConsumer.Close()

	// Handle signals for graceful shutdown
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)

	log.Println("Listening for responses...")
	log.Println("Press Ctrl+C to exit")

	for {
		select {
		case <-signals:
			log.Println("Shutting down...")
			return
		case err := <-partitionConsumer.Errors():
			log.Printf("Consumer error: %v", err)
		case msg := <-partitionConsumer.Messages():
			var responseMsg KafkaMessage
			if err := json.Unmarshal(msg.Value, &responseMsg); err != nil {
				log.Printf("Failed to unmarshal message: %v", err)
				continue
			}

			// Skip messages without TaskToken
			if responseMsg.TaskToken == "" {
				log.Printf("Message has no TaskToken, skipping (correlationID: %s)", responseMsg.CorrelationID)
				continue
			}

			// Decode the TaskToken
			taskToken, err := base64.StdEncoding.DecodeString(responseMsg.TaskToken)
			if err != nil {
				log.Printf("Failed to decode TaskToken: %v", err)
				continue
			}

			log.Printf("Received response for correlationID: %s", responseMsg.CorrelationID)
			log.Printf("Response payload: %s", responseMsg.Payload)

			// Complete the activity asynchronously
			err = temporalClient.CompleteActivity(context.Background(), taskToken, responseMsg.Payload, nil)
			if err != nil {
				log.Printf("Failed to complete activity: %v", err)
				continue
			}

			log.Printf("Activity completed successfully! (correlationID: %s)", responseMsg.CorrelationID)
		}
	}
}
