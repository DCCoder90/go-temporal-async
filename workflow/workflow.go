package workflow

import (
	"temporal-kafka-example/activities"
	"time"

	"go.temporal.io/sdk/workflow"
)

const TaskQueueName = "kafka-task-queue"

// KafkaWorkflow executes three activities: Before, Kafka, After
func KafkaWorkflow(ctx workflow.Context, message string) (string, error) {
	logger := workflow.GetLogger(ctx)

	// Activity options with longer timeout for Kafka activity
	activityOptions := workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Minute,
	}
	ctx = workflow.WithActivityOptions(ctx, activityOptions)

	// Execute BeforeActivity
	logger.Info("Executing BeforeActivity")
	err := workflow.ExecuteActivity(ctx, activities.BeforeActivity).Get(ctx, nil)
	if err != nil {
		logger.Error("BeforeActivity failed", "error", err)
		return "", err
	}

	// Execute KafkaActivity
	logger.Info("Executing KafkaActivity")
	var response string
	err = workflow.ExecuteActivity(ctx, activities.KafkaActivity, message).Get(ctx, &response)
	if err != nil {
		logger.Error("KafkaActivity failed", "error", err)
		return "", err
	}

	// Execute AfterActivity
	logger.Info("Executing AfterActivity")
	err = workflow.ExecuteActivity(ctx, activities.AfterActivity).Get(ctx, nil)
	if err != nil {
		logger.Error("AfterActivity failed", "error", err)
		return "", err
	}

	logger.Info("Workflow completed successfully", "response", response)
	return response, nil
}
