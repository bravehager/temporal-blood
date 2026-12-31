package bench

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
)

func stepMocked(ctx context.Context, n int) (int, error) { return n + 1, nil }

func flakyMocked(ctx context.Context) (string, error) {
	attempt := activity.GetInfo(ctx).Attempt
	if attempt < 3 {
		return "", fmt.Errorf("attempt %d fails", attempt)
	}
	return fmt.Sprintf("attempt %d worked", attempt), nil
}

// The tests that `run.py` repeats start here.

func TestOneActivity(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	env.OnActivity(Greet, mock.Anything, "Temporal").Return("Hello Temporal!", nil)

	env.ExecuteWorkflow(OneActivity, "Temporal")

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	var result string
	require.NoError(t, env.GetWorkflowResult(&result))
	require.Equal(t, "Hello Temporal!", result)
}

func TestTenActivities(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	env.OnActivity(Step, mock.Anything, mock.Anything).Return(stepMocked)

	env.ExecuteWorkflow(TenActivities, 0)

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	var result int
	require.NoError(t, env.GetWorkflowResult(&result))
	require.Equal(t, 10, result)
}

func TestRetriedActivity(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	env.OnActivity(Flaky, mock.Anything).Return(flakyMocked)

	env.ExecuteWorkflow(RetriedActivity)

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	var result string
	require.NoError(t, env.GetWorkflowResult(&result))
	require.Equal(t, "attempt 3 worked", result)
}

func TestSleepADay(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	env.ExecuteWorkflow(SleepADay)

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	var result string
	require.NoError(t, env.GetWorkflowResult(&result))
	require.Equal(t, "all done", result)
}
