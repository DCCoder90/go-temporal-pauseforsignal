package workflows

import (
	"retry/activities"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

const (
	RetrySignalName     = "RetrySignal"
	TaskQueue           = "retry-demo-queue"
	MaxRetriesBeforeCAN = 100
)

type WorkflowState struct {
	Status       string
	RetryCount   int
	LastError    string
	WaitingSince time.Time
}

type MyWorkflowInput struct {
	InitialData string
	RetryCount  int
}

// This workflow demonstrates the "Pause for Signal" retry pattern.
func MyWorkflow(ctx workflow.Context, input MyWorkflowInput) error {
	logger := workflow.GetLogger(ctx)

	ao := workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 1,
		},
	}
	ctx = workflow.WithActivityOptions(ctx, ao)

	state := WorkflowState{
		Status:     "Running",
		RetryCount: input.RetryCount,
	}

	_ = workflow.SetQueryHandler(ctx, "getState", func() (WorkflowState, error) {
		return state, nil
	})

	var retrySignalReceived bool
	signalChan := workflow.GetSignalChannel(ctx, RetrySignalName)

	// This is a Goroutine that listens for signals without blocking the main workflow
	workflow.Go(ctx, func(gCtx workflow.Context) {
		for {
			var signalVal string
			signalChan.Receive(gCtx, &signalVal)
			retrySignalReceived = true
		}
	})

	for {
		if state.RetryCount >= MaxRetriesBeforeCAN {
			logger.Info("Continuing as new to prevent history growth", "retryCount", state.RetryCount)
			return workflow.NewContinueAsNewError(ctx, MyWorkflow, MyWorkflowInput{
				InitialData: input.InitialData,
				RetryCount:  0,
			})
		}

		state.Status = "ExecutingActivity"
		state.RetryCount++

		logger.Info("Attempting activity", "attempt", state.RetryCount)

		var result string
		err := workflow.ExecuteActivity(ctx, activities.FailActivity, input.InitialData).Get(ctx, &result)

		if err == nil {
			state.Status = "Completed"
			logger.Info("Activity succeeded", "result", result)
			return nil
		}

		state.Status = "WaitingForRetrySignal"
		state.LastError = err.Error()
		state.WaitingSince = workflow.Now(ctx)

		logger.Warn("Activity failed, waiting for retry signal", "error", err, "retryCount", state.RetryCount)

		retrySignalReceived = false

		// Workflow pauses here until RetrySignal is received externally
		if err := workflow.Await(ctx, func() bool { return retrySignalReceived }); err != nil {
			return err
		}

		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}
