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
	workflowID := flag.String("id", "retry-demo-workflow", "Workflow ID to signal")
	message := flag.String("msg", "retry-requested", "Signal message/reason")
	flag.Parse()

	c, err := client.Dial(client.Options{
		HostPort: "localhost:5533",
	})
	if err != nil {
		log.Fatalln("Unable to create Temporal client:", err)
	}
	defer c.Close()

	// This simulates an external signal unblocking the waiting workflow
	err = c.SignalWorkflow(
		context.Background(),
		*workflowID,
		"", // Empty RunID targets current run
		workflows.RetrySignalName,
		*message,
	)
	if err != nil {
		log.Fatalln("Unable to send signal:", err)
	}

	fmt.Printf("Signal sent to workflow %s\n", *workflowID)
}
