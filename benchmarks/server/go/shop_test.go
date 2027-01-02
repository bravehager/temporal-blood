// What a test in Go looks like (docs/TEST_SERVER.md).
//
// usage: TEST_SERVER=/path/to/temporal-blood-server go test -run TestOrderIsChargedOnce .
package bench

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/namespace/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/durationpb"
)

// shopFor is a workflow that charges, waits an hour and ships, and its activities.
// Without a key another attempt charges again.
func shopFor(w worker.Worker, hasKey bool) *atomic.Int32 {
	var charges atomic.Int32
	w.RegisterActivityWithOptions(func(context.Context) error {
		if !hasKey || charges.Load() == 0 {
			charges.Add(1)
		}
		return nil
	}, activity.RegisterOptions{Name: "charge"})
	w.RegisterActivityWithOptions(func(context.Context) error { return nil }, activity.RegisterOptions{Name: "ship"})
	w.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
		if err := workflow.ExecuteActivity(ctx, "charge").Get(ctx, nil); err != nil {
			return err
		}
		if err := workflow.Sleep(ctx, time.Hour); err != nil {
			return err
		}
		return workflow.ExecuteActivity(ctx, "ship").Get(ctx, nil)
	}, workflow.RegisterOptions{Name: "Order"})
	return &charges
}

// inNamespace gives the test a namespace, and with it a clock and faults of its own.
func inNamespace(t *testing.T, c client.Client, name string) (own client.Client, seed func(faults string), story func() string) {
	ctx, service := context.Background(), c.WorkflowService()
	_, err := service.RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{Namespace: name, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	require.NoError(t, err)
	own, err = client.NewClientFromExisting(c, client.Options{Namespace: name, Logger: quiet{}})
	require.NoError(t, err)
	return own, func(faults string) {
			_, err := service.UpdateNamespace(ctx, &workflowservice.UpdateNamespaceRequest{Namespace: name, UpdateInfo: &namespace.UpdateNamespaceInfo{Data: map[string]string{"faults": faults}}})
			require.NoError(t, err)
		}, func() string {
			d, err := service.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: name})
			require.NoError(t, err)
			return d.NamespaceInfo.Data["story"]
		}
}

func TestOrderIsChargedOnce(t *testing.T) {
	server, err := testsuite.StartDevServer(context.Background(), testsuite.DevServerOptions{
		ExistingPath: os.Getenv("TEST_SERVER"), ExtraArgs: []string{"--time-skipping"}, ClientOptions: &client.Options{Logger: quiet{}}})
	require.NoError(t, err)
	t.Cleanup(func() { server.Stop() })
	for _, hasKey := range []bool{true, false} {
		t.Run(fmt.Sprintf("has a key: %t", hasKey), func(t *testing.T) {
			t.Parallel()
			c, seed, story := inNamespace(t, server.Client(), fmt.Sprintf("shop-%t", hasKey))
			w := worker.New(c, "shop", worker.Options{})
			charges := shopFor(w, hasKey)
			require.NoError(t, w.Start())
			defer w.Stop()
			found, begun := 0, time.Now()
			for n := range 500 {
				charges.Store(0)
				seed(fmt.Sprintf("seed=%d workers_fail=often", n))
				run, err := c.ExecuteWorkflow(context.Background(), client.StartWorkflowOptions{ID: "order-1", TaskQueue: "shop"}, "Order")
				require.NoError(t, err)
				require.NoError(t, run.Get(context.Background(), nil), story())
				if charges.Load() != 1 {
					if found++; found == 1 {
						t.Logf("charged %d times\n%s", charges.Load(), story())
					}
				}
			}
			t.Logf("found in %d of 500 runs, %.0f a second", found, 500/time.Since(begun).Seconds())
			require.Equal(t, hasKey, found == 0)
		})
	}
}
