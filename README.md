# Temporal Kafka Example

A Temporal workflow that demonstrates async activity completion with Kafka.

## Setup

1. Start all services:
   ```bash
   docker-compose up -d
   ```

2. Wait for Temporal and Kafka to initialize.

## Running the Example

Open four separate terminals:

**Terminal 1 - Start the worker:**
```bash
go run ./worker
```

**Terminal 2 - Start the completer:**
```bash
go run ./completer
```

**Terminal 3 - Start the Kafka responder:**
```bash
go run ./responder
```

**Terminal 4 - Start the workflow:**
```bash
go run ./starter
```

## Flow

1. Workflow starts and executes `BeforeActivity` (logs "Before")
2. `KafkaActivity` publishes a message to Kafka and **returns immediately**
3. The responder displays the message and prompts you to type a response
4. The completer receives the response and completes the activity
5. `AfterActivity` executes (logs "After")
6. Workflow completes

## Alternate

If passing the TaskToken through Kafka is not possible for your case, you can use `CompleteActivityByID`:

```go
err := temporalClient.CompleteActivityByID(
    context.Background(),
    "default",           // namespace
    workflowID,          // you need to pass this through Kafka instead
    "",                  // runID (empty = latest)
    activityID,          // you need to pass this through Kafka
    result,
    nil,
)
```

This requires passing `WorkflowID` and `ActivityID` instead of `TaskToken`.

## Keep in mind!

The `StartToCloseTimeout` still applies to the total time from activity start to completion (including async wait time). Set this appropriately for your use case.

```go
activityOptions := workflow.ActivityOptions{
    StartToCloseTimeout: 10 * time.Minute,  // Total allowed time
}
```

**NOTE:** *This example was created with assistance from Claude Opus 4.5.*
