// Package bench has the four workflows, and the activities that they call.
package bench

import (
	"context"
	"errors"
	"time"

	"go.temporal.io/sdk/workflow"
)

var errMocked = errors.New("the tests mock this")

func Greet(ctx context.Context, name string) (string, error) { return "", errMocked }

func Step(ctx context.Context, n int) (int, error) { return 0, errMocked }

func Flaky(ctx context.Context) (string, error) { return "", errMocked }

func OneActivity(ctx workflow.Context, name string) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
	var result string
	err := workflow.ExecuteActivity(ctx, Greet, name).Get(ctx, &result)
	return result, err
}

func TenActivities(ctx workflow.Context, n int) (int, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
	for i := 0; i < 10; i++ {
		if err := workflow.ExecuteActivity(ctx, Step, n).Get(ctx, &n); err != nil {
			return 0, err
		}
	}
	return n, nil
}

func RetriedActivity(ctx workflow.Context) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
	var result string
	err := workflow.ExecuteActivity(ctx, Flaky).Get(ctx, &result)
	return result, err
}

func SleepADay(ctx workflow.Context) (string, error) {
	if err := workflow.Sleep(ctx, 24*time.Hour); err != nil {
		return "", err
	}
	return "all done", nil
}
