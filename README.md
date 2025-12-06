# Signal-Based Retry Pattern Demo

This demo demonstrates the "Pause for Signal" retry pattern in Temporal. Instead of relying on time-based retries, the workflow waits for an external signal before retrying a failed activity.

## How It Works

1. Activity executes and fails
2. Workflow catches the failure and enters a waiting state
3. Workflow blocks on `workflow.Await()` until a `RetrySignal` is received
4. External system (operator, monitoring tool, etc.) sends the signal
5. Workflow retries the activity
6. Repeat until success

## Running the Demo

**1. Run Temporal:**

```bash
docker-compose up -d
```

**2. Start the Worker:**

```bash
go run worker/main.go
```

**3. Start a Workflow:**

```bash
go run starter/main.go
```

**4. Send Retry Signals:**

The activity is configured to fail 3 times. Send signals to trigger retries:

```bash
go run signal/main.go
```

After the third failure and signal sent the activity should succeed. 