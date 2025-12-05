package main

import (
	"log"
	"temporal-kafka-example/activities"
	"temporal-kafka-example/workflow"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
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

	// Create worker
	w := worker.New(c, workflow.TaskQueueName, worker.Options{})

	// Register workflow and activities
	w.RegisterWorkflow(workflow.KafkaWorkflow)
	w.RegisterActivity(activities.BeforeActivity)
	w.RegisterActivity(activities.KafkaActivity)
	w.RegisterActivity(activities.AfterActivity)

	log.Println("Starting Temporal worker...")
	err = w.Run(worker.InterruptCh())
	if err != nil {
		log.Fatalln("Unable to start worker:", err)
	}
}
