package main

import (
	"context"
	"log"
	"temporal-kafka-example/workflow"

	"go.temporal.io/sdk/client"
)

func main() {
	// Create Temporal client
	c, err := client.Dial(client.Options{
		HostPort: "localhost:5533",
	})
	if err != nil {
		log.Fatalln("Unable to create Temporal client:", err)
	}
	defer c.Close()

	// Workflow options
	workflowOptions := client.StartWorkflowOptions{
		ID:        "kafka-workflow",
		TaskQueue: workflow.TaskQueueName,
	}

	// Start the workflow
	message := "Hello from Temporal!"
	we, err := c.ExecuteWorkflow(context.Background(), workflowOptions, workflow.KafkaWorkflow, message)
	if err != nil {
		log.Fatalln("Unable to execute workflow:", err)
	}

	log.Printf("Started workflow: WorkflowID=%s, RunID=%s\n", we.GetID(), we.GetRunID())

	// Wait for workflow completion
	var result string
	err = we.Get(context.Background(), &result)
	if err != nil {
		log.Fatalln("Workflow failed:", err)
	}

	log.Printf("Workflow completed! Result: %s\n", result)
}
