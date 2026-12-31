package bench

import (
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"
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

// rapid runs one case after another, so the parts run side by side.
func TestAnOrderIsNeverLeftHalfDone(t *testing.T) {
	parts, _ := strconv.Atoi(os.Getenv("PARTS"))
	for part := range max(parts, 1) {
		t.Run(strconv.Itoa(part), func(t *testing.T) {
			t.Parallel()
			rapid.Check(t, neverHalfDone)
		})
	}
}

// tally counts the cases that ran: a dot in the file TALLY for each that
// passed, and an F for each that failed.
var tally, _ = os.OpenFile(os.Getenv("TALLY"), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)

func count(t *rapid.T) {
	if t.Failed() {
		tally.WriteString("F")
	} else {
		tally.WriteString(".")
	}
}

func neverHalfDone(t *rapid.T) {
	defer count(t)
	order := Order{ID: "order-1", Lines: lines.Draw(t, "lines")}
	troubles := map[string]Trouble{}
	for _, name := range []string{"reserve", "charge", "ship"} {
		troubles[name] = trouble(true).Draw(t, name)
	}
	for _, name := range []string{"release", "refund", "recall"} {
		troubles[name] = trouble(false).Draw(t, name)
	}
	shop := NewShop(troubles)
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivity(shop)
	if rapid.Bool().Draw(t, "is canceled") {
		after := rapid.IntRange(1, 120).Draw(t, "canceled after minutes")
		env.RegisterDelayedCallback(env.CancelWorkflow, time.Duration(after)*time.Minute-30*time.Second)
	}
	env.ExecuteWorkflow(FulfillOrder, order)
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	var end string
	require.NoError(t, env.GetWorkflowResult(&end))
	check(t, order, shop, end)
}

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
