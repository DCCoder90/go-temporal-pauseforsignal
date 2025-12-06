package main

import (
	"context"
	"flag"
	"fmt"
	"log"

	"retry/workflows"

	"go.temporal.io/sdk/client"
)

func main() {
	workflowID := flag.String("id", "retry-demo-workflow", "Workflow ID")
	data := flag.String("data", "sample-data", "Data to process")
	flag.Parse()

	c, err := client.Dial(client.Options{
		HostPort: "localhost:5533",
	})
	if err != nil {
		log.Fatalln("Unable to create Temporal client:", err)
	}
	defer c.Close()

	options := client.StartWorkflowOptions{
		ID:        *workflowID,
		TaskQueue: workflows.TaskQueue,
	}

	input := workflows.MyWorkflowInput{
		InitialData: *data,
	}

	we, err := c.ExecuteWorkflow(context.Background(), options, workflows.MyWorkflow, input)
	if err != nil {
		log.Fatalln("Unable to start workflow:", err)
	}

	fmt.Printf("Workflow started: ID=%s, RunID=%s\n", we.GetID(), we.GetRunID())
	fmt.Printf("\nSend retry signal: go run signal/main.go -id %s\n", we.GetID())
	fmt.Printf("Query state:       temporal workflow query --workflow-id %s --name getState\n", we.GetID())
}
