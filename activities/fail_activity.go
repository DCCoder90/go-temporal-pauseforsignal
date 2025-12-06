package activities

import (
	"context"
	"fmt"
	"time"

	"go.temporal.io/sdk/activity"
)

var (
	failureCount = 0
	successAfter = 3
)

// Simulates an external service that fails a configurable number of times before succeeding.
func FailActivity(ctx context.Context, data string) (string, error) {
	logger := activity.GetLogger(ctx)

	logger.Info("FailActivity executing", "data", data, "failureCount", failureCount)

	time.Sleep(500 * time.Millisecond)

	// Fails until failureCount exceeds successAfter threshold (variables above)
	failureCount++
	if failureCount <= successAfter {
		return "", fmt.Errorf("simulated failure #%d (will succeed after %d)", failureCount, successAfter)
	}

	failureCount = 0
	result := fmt.Sprintf("Successfully processed: %s", data)
	logger.Info("Activity completed", "result", result)
	return result, nil
}

func ResetFailureCount() {
	failureCount = 0
}

func SetSuccessAfter(n int) {
	successAfter = n
}
