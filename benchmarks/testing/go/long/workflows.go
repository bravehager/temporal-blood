// Package bench has a workflow with a long history.
package bench

import (
	"context"
	"time"

	"go.temporal.io/sdk/workflow"
)

func Step(ctx context.Context, n int) (int, error) { return n + 1, nil }

func ManySteps(ctx workflow.Context, steps int) (int, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
	n := 0
	for i := 0; i < steps; i++ {
		if err := workflow.ExecuteActivity(ctx, Step, n).Get(ctx, &n); err != nil {
			return 0, err
		}
	}
	return n, nil
}
