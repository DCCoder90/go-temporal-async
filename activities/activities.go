package activities

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/IBM/sarama"
	"go.temporal.io/sdk/activity"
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

func BeforeActivity(ctx context.Context) error {
	log.Println("Before")
	return nil
}

func AfterActivity(ctx context.Context) error {
	log.Println("After")
	return nil
}

// KafkaActivity publishes a message to Kafka and returns immediately.
func KafkaActivity(ctx context.Context, message string) (string, error) {
	logger := activity.GetLogger(ctx)

	// Get activity info including the TaskToken
	activityInfo := activity.GetInfo(ctx)
	taskToken := activityInfo.TaskToken

	// Generate a correlation ID for this request
	correlationID := fmt.Sprintf("corr-%d", time.Now().UnixNano())

	config := sarama.NewConfig()
	config.Producer.Return.Successes = true
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Retry.Max = 5

	producer, err := sarama.NewSyncProducer([]string{KafkaBroker}, config)
	if err != nil {
		return "", fmt.Errorf("failed to create producer: %w", err)
	}
	defer producer.Close()

	requestMsg := KafkaMessage{
		CorrelationID: correlationID,
		Payload:       message,
		TaskToken:     base64.StdEncoding.EncodeToString(taskToken),
	}

	msgBytes, err := json.Marshal(requestMsg)
	if err != nil {
		return "", fmt.Errorf("failed to marshal message: %w", err)
	}

	// Publish message to request topic
	_, _, err = producer.SendMessage(&sarama.ProducerMessage{
		Topic: RequestTopic,
		Key:   sarama.StringEncoder(correlationID),
		Value: sarama.ByteEncoder(msgBytes),
	})
	if err != nil {
		return "", fmt.Errorf("failed to send message: %w", err)
	}

	logger.Info("Published message to Kafka, returning immediately.", "correlationID", correlationID, "message", message)
	log.Printf("KafkaActivity: Message sent to Kafka (correlationID: %s), returing to workflow", correlationID)

	// Return ErrResultPending to signal that this will be completed asynchronously.
	return "", activity.ErrResultPending
}
