package bench

import (
	"context"
	"errors"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/timeskipping"
	"go.temporal.io/sdk/worker"
	"pgregory.net/rapid"
)

var lines = rapid.SliceOfN(rapid.Custom(func(t *rapid.T) Line {
	return Line{rapid.IntRange(0, 19).Draw(t, "sku"), rapid.IntRange(1, 5).Draw(t, "quantity"), rapid.IntRange(1, 10_000).Draw(t, "cents")}
}), 1, 20)

func trouble(canRefuse bool) *rapid.Generator[Trouble] {
	return rapid.Custom(func(t *rapid.T) Trouble {
		trouble := Trouble{Attempts: rapid.IntRange(0, 3).Draw(t, "attempts"), AfterWork: rapid.Bool().Draw(t, "after work")}
		// One in eight is refused.
		trouble.Refused = canRefuse && rapid.IntRange(0, 7).Draw(t, "refused") == 7
		return trouble
	})
}

// Canceled half a minute before this minute, or not at all with 0.
var canceledAt = rapid.OneOf(rapid.Just(0), rapid.IntRange(1, 120))

// inParts runs `property` in parallel tests, each one order after another.
// -rapid.checks says how many orders each runs.
func inParts(t *testing.T, name string, property func(*rapid.T)) {
	parts, err := strconv.Atoi(os.Getenv("AT_ONCE"))
	require.NoError(t, err)
	for part := range parts {
		t.Run(name+strconv.Itoa(part), func(t *testing.T) {
			t.Parallel()
			rapid.Check(t, property)
		})
	}
}

func draw(t *rapid.T) (Order, *Shop, time.Duration) {
	order := Order{ID: uuid.NewString(), Lines: lines.Draw(t, "lines")}
	troubles := map[string]Trouble{}
	for _, name := range []string{"reserve", "charge", "ship"} {
		troubles[name] = trouble(true).Draw(t, name)
	}
	for _, name := range []string{"release", "refund", "recall"} {
		troubles[name] = trouble(false).Draw(t, name)
	}
	var after time.Duration
	if minute := canceledAt.Draw(t, "canceled at minute"); minute > 0 {
		after = time.Duration(minute)*time.Minute - 30*time.Second
	}
	return order, NewShop(troubles), after
}

// Go's own test environment. It has no server.
func TestInEnvironment(t *testing.T) {
	inParts(t, "", func(t *rapid.T) {
		order, shop, canceledAfter := draw(t)
		var suite testsuite.WorkflowTestSuite
		env := suite.NewTestWorkflowEnvironment()
		env.RegisterActivity(&Activities{shop: func(string) *Shop { return shop }})
		if canceledAfter > 0 {
			env.RegisterDelayedCallback(env.CancelWorkflow, canceledAfter)
		}
		env.ExecuteWorkflow(FulfillOrder, order)
		var end string
		require.NoError(t, env.GetWorkflowResult(&end))
		check(t, order, shop, end)
	})
}

// Temporal's dev server. There are SERVERS of them, each with a worker.
func TestOnDevServer(t *testing.T) {
	servers, err := strconv.Atoi(os.Getenv("SERVERS"))
	require.NoError(t, err)
	for range servers {
		server, err := timeskipping.StartDevServer(context.Background(), testsuite.DevServerOptions{
			ExistingPath: os.Getenv("TEMPORAL_DEV_SERVER"), LogLevel: "never", ClientOptions: &client.Options{Logger: silent{}},
		})
		require.NoError(t, err)
		shops := &Activities{}
		shops.shop = shops.find
		w := worker.New(server.Client(), "orders", worker.Options{})
		w.RegisterWorkflow(FulfillOrder)
		w.RegisterActivity(shops)
		require.NoError(t, w.Start())
		t.Cleanup(func() {
			w.Stop()
			require.NoError(t, server.Stop())
		})
		inParts(t, server.FrontendHostPort()+"/", func(t *rapid.T) {
			order, shop, canceledAfter := draw(t)
			shops.byID.Store(order.ID, shop)
			defer shops.byID.Delete(order.ID)
			end, err := fulfill(context.Background(), server.Client(), order, canceledAfter)
			require.NoError(t, err)
			check(t, order, shop, end)
		})
	}
}

// fulfill runs the workflow to its end, and skips its waits.
func fulfill(ctx context.Context, c client.Client, order Order, canceledAfter time.Duration) (end string, err error) {
	options := client.StartWorkflowOptions{ID: order.ID, TaskQueue: "orders", WorkflowExecutionTimeout: 24 * time.Hour}
	if canceledAfter == 0 {
		options.TimeSkippingConfig = &client.TimeSkippingConfig{Enabled: true}
	}
	run, err := c.ExecuteWorkflow(ctx, options, FulfillOrder, order)
	if err != nil {
		return "", err
	}
	if canceledAfter > 0 {
		_, err := timeskipping.FastForwardWorkflow(ctx, c, run, timeskipping.FastForwardWorkflowOptions{Duration: canceledAfter})
		if err == nil {
			_ = c.CancelWorkflow(ctx, order.ID, "") // it may be over
			_, err = timeskipping.FastForwardWorkflow(ctx, c, run, timeskipping.FastForwardWorkflowOptions{})
		}
		var interrupted *timeskipping.FastForwardInterruptedError
		if err != nil && !errors.As(err, &interrupted) {
			return "", err
		}
	}
	err = run.Get(ctx, &end)
	return end, err
}

// silent drops a line for each failed attempt.
type silent struct{}

func (silent) Debug(string, ...any) {}
func (silent) Info(string, ...any)  {}
func (silent) Warn(string, ...any)  {}
func (silent) Error(string, ...any) {}

func check(t *rapid.T, order Order, shop *Shop, end string) {
	total, paid := 0, -shop.refunded
	for _, line := range order.Lines {
		total += line.Quantity * line.Cents
	}
	for _, cents := range shop.charges {
		paid += cents
	}
	kept := shop.shipments - shop.recalled
	require.LessOrEqual(t, len(shop.charges), 1)
	require.LessOrEqual(t, shop.shipments, 1)
	if end == "shipped" {
		require.Equal(t, 1, kept)
		require.Equal(t, total, paid)
		require.Equal(t, order.Lines, shop.reserved)
	} else {
		require.Equal(t, 0, kept)
		require.Equal(t, 0, paid)
		require.Equal(t, NewShop(nil).stock, shop.stock)
	}
}
