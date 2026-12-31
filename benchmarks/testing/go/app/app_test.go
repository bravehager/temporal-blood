package app

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
)

// newApp is an environment with the whole app and a new store. A test that
// needs a failure mocks one activity with OnActivity. The others are real.
func newApp(t *testing.T) (*testsuite.TestWorkflowEnvironment, *Activities) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	real := &Activities{Store: NewStore()}
	env.RegisterActivity(real)
	env.RegisterWorkflow(CloseRegion)
	return env, real
}

func result[T any](t *testing.T, env *testsuite.TestWorkflowEnvironment) T {
	t.Helper()
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	var got T
	require.NoError(t, env.GetWorkflowResult(&got))
	return got
}

// failureType is the type of the application failure that ended the workflow.
func failureType(t *testing.T, env *testsuite.TestWorkflowEnvironment) string {
	t.Helper()
	require.True(t, env.IsWorkflowCompleted())
	var failure *temporal.ApplicationError
	require.ErrorAs(t, env.GetWorkflowError(), &failure)
	return failure.Type()
}

func requireCanceled(t *testing.T, env *testsuite.TestWorkflowEnvironment) {
	t.Helper()
	require.True(t, env.IsWorkflowCompleted())
	require.True(t, temporal.IsCanceledError(env.GetWorkflowError()))
}

func sorted(log []string) []string { return slices.Sorted(slices.Values(log)) }

// Orders

const (
	reserved = "reserved order-1"
	charged  = "charged order-1 43400"
	shipped  = "shipped order-1 to Leeds"
	emailed  = "emailed ann@example.com: Your order order-1"
	refunded = "refunded order-1 43400"
	released = "released order-1"
)

func TestOrderSucceeds(t *testing.T) {
	env, app := newApp(t)
	env.ExecuteWorkflow(PlaceOrder, exampleOrder())
	require.Equal(t, Receipt{"order-1", 43400, "track-order-1", true}, result[Receipt](t, env))
	require.Equal(t, []string{reserved, charged, shipped, emailed}, app.Store.Log)
}

func TestOrderAddsUpItsLines(t *testing.T) {
	env, app := newApp(t)
	order := exampleOrder()
	order.Lines = order.Lines[:3]
	env.ExecuteWorkflow(PlaceOrder, order)
	require.Equal(t, 1100, result[Receipt](t, env).Cents)
	require.Equal(t, map[string]int{"order-1": 1100}, app.Store.Charged)
}

func TestOrderOutOfStock(t *testing.T) {
	env, app := newApp(t)
	app.Store.Stock["sku-20"] = 0
	env.ExecuteWorkflow(PlaceOrder, exampleOrder())
	require.Equal(t, "OutOfStock", failureType(t, env))
	require.Empty(t, app.Store.Log)
}

func TestOrderCardDeclined(t *testing.T) {
	env, app := newApp(t)
	order := exampleOrder()
	order.Customer = exampleCustomer("declined")
	env.ExecuteWorkflow(PlaceOrder, order)
	require.Equal(t, "CardDeclined", failureType(t, env))
	require.Equal(t, []string{reserved, released}, app.Store.Log)
	require.Equal(t, 100, app.Store.Stock["sku-01"])
}

func TestOrderShippingRefused(t *testing.T) {
	env, app := newApp(t)
	env.OnActivity(app.CreateShipment, mock.Anything, mock.Anything).
		Return("", temporal.NewNonRetryableApplicationError("no such address", "NoSuchAddress", nil))
	env.ExecuteWorkflow(PlaceOrder, exampleOrder())
	require.Equal(t, "NoSuchAddress", failureType(t, env))
	require.Equal(t, []string{reserved, charged, refunded, released}, app.Store.Log)
}

func TestOrderChargeRetried(t *testing.T) {
	env, app := newApp(t)
	env.OnActivity(app.ChargeCard, mock.Anything, mock.Anything).Return(func(ctx context.Context, charge Charge) error {
		if activity.GetInfo(ctx).Attempt < 3 {
			return errors.New("the payment provider is down")
		}
		return app.ChargeCard(ctx, charge)
	})
	env.ExecuteWorkflow(PlaceOrder, exampleOrder())
	require.Equal(t, 43400, result[Receipt](t, env).Cents)
	require.Equal(t, []string{reserved, charged, shipped, emailed}, app.Store.Log)
}

func TestOrderShippingTimesOut(t *testing.T) {
	env, app := newApp(t)
	attempts := 0
	env.OnActivity(app.CreateShipment, mock.Anything, mock.Anything).Return(func(context.Context, Order) (string, error) {
		attempts++
		return "", errors.New("the carrier is down")
	})
	env.ExecuteWorkflow(PlaceOrder, exampleOrder())
	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())
	require.Greater(t, attempts, 3)
	require.Equal(t, []string{reserved, charged, refunded, released}, app.Store.Log)
}

func TestOrderReceiptFails(t *testing.T) {
	env, app := newApp(t)
	env.OnActivity(app.SendEmail, mock.Anything, mock.Anything).Return(errors.New("the mail server is down"))
	env.ExecuteWorkflow(PlaceOrder, exampleOrder())
	require.Equal(t, Receipt{"order-1", 43400, "track-order-1", false}, result[Receipt](t, env))
	require.Equal(t, []string{reserved, charged, shipped}, app.Store.Log)
}

func TestOrderCanceled(t *testing.T) {
	env, app := newApp(t)
	env.RegisterDelayedCallback(env.CancelWorkflow, 30*time.Minute)
	env.ExecuteWorkflow(PlaceOrder, exampleOrder())
	requireCanceled(t, env)
	require.Equal(t, []string{reserved, charged, refunded, released}, app.Store.Log)
}

func TestOrderWithoutLines(t *testing.T) {
	env, app := newApp(t)
	order := exampleOrder()
	order.Lines = nil
	env.ExecuteWorkflow(PlaceOrder, order)
	require.Equal(t, "InvalidOrder", failureType(t, env))
	require.Empty(t, app.Store.Log)
}

// Subscriptions

func payments(cents int) []string {
	var log []string
	for month := 1; month <= 12; month++ {
		log = append(log, fmt.Sprintf("charged sub-1-%d %d", month, cents))
	}
	return log
}

func TestSubscriptionRunsItsYear(t *testing.T) {
	env, app := newApp(t)
	env.ExecuteWorkflow(Subscribe, exampleSubscription("4242"))
	require.Equal(t, SubscriptionStatus{"completed", "basic", 12}, result[SubscriptionStatus](t, env))
	require.Equal(t, payments(900), app.Store.Log)
}

func TestSubscriptionCanceledInTrial(t *testing.T) {
	env, app := newApp(t)
	env.RegisterDelayedCallback(func() { env.SignalWorkflow("cancel_subscription", nil) }, 24*time.Hour)
	env.ExecuteWorkflow(Subscribe, exampleSubscription("4242"))
	require.Equal(t, SubscriptionStatus{"canceled", "basic", 0}, result[SubscriptionStatus](t, env))
	require.Empty(t, app.Store.Log)
}

func TestSubscriptionPlanChangedInTrial(t *testing.T) {
	env, app := newApp(t)
	env.RegisterDelayedCallback(func() { env.SignalWorkflow("change_plan", "pro") }, 24*time.Hour)
	env.ExecuteWorkflow(Subscribe, exampleSubscription("4242"))
	require.Equal(t, SubscriptionStatus{"completed", "pro", 12}, result[SubscriptionStatus](t, env))
	require.Equal(t, payments(2900), app.Store.Log)
}

func TestSubscriptionTwoSignals(t *testing.T) {
	env, app := newApp(t)
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow("change_plan", "pro")
		env.SignalWorkflow("change_plan", "team")
	}, 24*time.Hour)
	env.ExecuteWorkflow(Subscribe, exampleSubscription("4242"))
	require.Equal(t, SubscriptionStatus{"completed", "team", 12}, result[SubscriptionStatus](t, env))
	require.Equal(t, payments(4900), app.Store.Log)
}

func TestSubscriptionUnpaid(t *testing.T) {
	env, app := newApp(t)
	env.ExecuteWorkflow(Subscribe, exampleSubscription("declined"))
	require.Equal(t, SubscriptionStatus{"unpaid", "basic", 0}, result[SubscriptionStatus](t, env))
	require.Empty(t, app.Store.Log)
}

func TestSubscriptionChargeRetried(t *testing.T) {
	env, app := newApp(t)
	env.OnActivity(app.ChargeCard, mock.Anything, mock.Anything).Return(func(ctx context.Context, charge Charge) error {
		if charge.ID == "sub-1-1" && activity.GetInfo(ctx).Attempt == 1 {
			return errors.New("the payment provider is down")
		}
		return app.ChargeCard(ctx, charge)
	})
	env.ExecuteWorkflow(Subscribe, exampleSubscription("4242"))
	require.Equal(t, SubscriptionStatus{"completed", "basic", 12}, result[SubscriptionStatus](t, env))
	require.Equal(t, payments(900), app.Store.Log)
}

// The end of a month

const mailed = "emailed books@example.com: 2026-12 is closed"

var regions = []string{"north", "south", "east", "west", "online"}

func forRegions(format string) []string {
	var log []string
	for _, name := range regions {
		log = append(log, fmt.Sprintf(format, name))
	}
	return sorted(log)
}

// breakReports makes the reports of these regions fail.
func breakReports(env *testsuite.TestWorkflowEnvironment, app *Activities, broken ...string) {
	env.OnActivity(app.BuildReport, mock.Anything, mock.Anything).Return(func(ctx context.Context, region Region) (int, error) {
		if slices.Contains(broken, region.Name) {
			return 0, temporal.NewNonRetryableApplicationError("the ledger is damaged", "Damaged", nil)
		}
		return app.BuildReport(ctx, region)
	})
}

func TestCloseSucceeds(t *testing.T) {
	env, app := newApp(t)
	env.ExecuteWorkflow(CloseMonth, Close{"2026-12", regions})
	require.Equal(t, Summary{16500, []string{}}, result[Summary](t, env))
	require.Equal(t, forRegions("reported %s"), sorted(app.Store.Log[:5]))
	require.Equal(t, []string{mailed}, app.Store.Log[5:])
}

func TestCloseOneRegionFails(t *testing.T) {
	env, app := newApp(t)
	breakReports(env, app, "east")
	env.ExecuteWorkflow(CloseMonth, Close{"2026-12", regions})
	require.Equal(t, Summary{13200, []string{"east"}}, result[Summary](t, env))
	require.Len(t, app.Store.Log, 5)
	require.Equal(t, mailed, app.Store.Log[4])
}

func TestCloseEveryRegionFails(t *testing.T) {
	env, app := newApp(t)
	breakReports(env, app, regions...)
	env.ExecuteWorkflow(CloseMonth, Close{"2026-12", regions})
	require.Equal(t, "NothingClosed", failureType(t, env))
	require.Empty(t, app.Store.Log)
}

func TestCloseWithoutRegions(t *testing.T) {
	env, app := newApp(t)
	env.ExecuteWorkflow(CloseMonth, Close{"2026-12", nil})
	require.Equal(t, Summary{0, []string{}}, result[Summary](t, env))
	require.Equal(t, []string{mailed}, app.Store.Log)
}

func TestCloseWithFakeRegions(t *testing.T) {
	env, app := newApp(t)
	env.OnWorkflow(CloseRegion, mock.Anything, mock.Anything).Return(7, nil)
	env.ExecuteWorkflow(CloseMonth, Close{"2026-12", regions})
	require.Equal(t, Summary{35, []string{}}, result[Summary](t, env))
	require.Equal(t, []string{mailed}, app.Store.Log)
}

func TestCloseCanceled(t *testing.T) {
	env, app := newApp(t)
	env.RegisterDelayedCallback(env.CancelWorkflow, 30*time.Minute)
	env.ExecuteWorkflow(CloseMonth, Close{"2026-12", regions})
	requireCanceled(t, env)
	require.Equal(t, forRegions("recorded %s: canceled"), sorted(app.Store.Log))
}

// Imports

func processed(parts int) []string {
	var log []string
	for n := 1; n <= parts; n++ {
		log = append(log, fmt.Sprintf("processed %d", n))
	}
	return log
}

func TestImportSucceeds(t *testing.T) {
	env, app := newApp(t)
	env.ExecuteWorkflow(ImportRows, exampleImport(8))
	got := result[ImportResult](t, env)
	require.Equal(t, 64, got.Rows)
	require.Equal(t, 3168, got.Cents)
	require.Equal(t, processed(8), sorted(app.Store.Log[:8]))
	require.Equal(t, []string{"merged import-1"}, app.Store.Log[8:])
}

func TestImportPartRetried(t *testing.T) {
	env, app := newApp(t)
	env.OnActivity(app.ProcessPart, mock.Anything, mock.Anything).Return(func(ctx context.Context, part Part) (PartResult, error) {
		if part.Number == 3 && activity.GetInfo(ctx).Attempt == 1 {
			return PartResult{}, errors.New("the disk is full")
		}
		return app.ProcessPart(ctx, part)
	})
	env.ExecuteWorkflow(ImportRows, exampleImport(8))
	require.Equal(t, 3168, result[ImportResult](t, env).Cents)
	require.Equal(t, processed(8), sorted(app.Store.Log[:8]))
	require.Equal(t, []string{"merged import-1"}, app.Store.Log[8:])
}

func TestImportPartFails(t *testing.T) {
	env, app := newApp(t)
	env.OnActivity(app.ProcessPart, mock.Anything, mock.Anything).Return(func(ctx context.Context, part Part) (PartResult, error) {
		if part.Number == 3 {
			return PartResult{}, temporal.NewNonRetryableApplicationError("part 3 can't be read", "Unreadable", nil)
		}
		return app.ProcessPart(ctx, part)
	})
	env.ExecuteWorkflow(ImportRows, exampleImport(8))
	require.Equal(t, "Unreadable", failureType(t, env))
	require.NotContains(t, app.Store.Log, "merged import-1")
}

func TestImportPartTimesOut(t *testing.T) {
	env, app := newApp(t)
	attempts := 0
	env.OnActivity(app.ProcessPart, mock.Anything, mock.Anything).Return(func(ctx context.Context, part Part) (PartResult, error) {
		if part.Number == 3 {
			attempts++
			return PartResult{}, errors.New("the disk is full")
		}
		return app.ProcessPart(ctx, part)
	})
	env.ExecuteWorkflow(ImportRows, exampleImport(8))
	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())
	require.Greater(t, attempts, 3)
	require.NotContains(t, app.Store.Log, "merged import-1")
}

func TestImportKeepsTheOrder(t *testing.T) {
	env, _ := newApp(t)
	job := exampleImport(8)
	slices.Reverse(job.Parts)
	env.ExecuteWorkflow(ImportRows, job)
	require.Equal(t, []int{8, 7, 6, 5, 4, 3, 2, 1}, result[ImportResult](t, env).Parts)
}

func TestImportOnePart(t *testing.T) {
	env, app := newApp(t)
	env.ExecuteWorkflow(ImportRows, exampleImport(1))
	require.Equal(t, ImportResult{[]int{1}, 8, 116}, result[ImportResult](t, env))
	require.Equal(t, []string{"processed 1", "merged import-1"}, app.Store.Log)
}

// Expenses

// answer is how an update went.
type answer struct{ err error }

func (a *answer) Accept()                   {}
func (a *answer) Reject(err error)          { a.err = err }
func (a *answer) Complete(_ any, err error) { a.err = err }

func (a *answer) failureType(t *testing.T) string {
	t.Helper()
	var failure *temporal.ApplicationError
	require.ErrorAs(t, a.err, &failure)
	return failure.Type()
}

func TestExpenseApproved(t *testing.T) {
	env, app := newApp(t)
	var approved answer
	env.RegisterDelayedCallback(func() { env.UpdateWorkflow("approve", "1", &approved, "Bob") }, 0)
	env.ExecuteWorkflow(ApproveExpense, exampleExpense(20))
	require.NoError(t, approved.err)
	require.Equal(t, Decision{"approved", "Bob", false}, result[Decision](t, env))
	require.Equal(t, []string{"recorded expense-1: approved by Bob"}, app.Store.Log)
}

func TestExpenseRejected(t *testing.T) {
	env, app := newApp(t)
	var rejected answer
	env.RegisterDelayedCallback(func() { env.UpdateWorkflow("reject", "1", &rejected, Rejection{"Bob", "no receipts"}) }, 0)
	env.ExecuteWorkflow(ApproveExpense, exampleExpense(20))
	require.NoError(t, rejected.err)
	require.Equal(t, Decision{"rejected", "Bob", false}, result[Decision](t, env))
	require.Equal(t, []string{"recorded expense-1: rejected by Bob"}, app.Store.Log)
}

func TestExpenseNobodyAnswers(t *testing.T) {
	env, app := newApp(t)
	env.ExecuteWorkflow(ApproveExpense, exampleExpense(20))
	require.Equal(t, Decision{"rejected", "nobody", true}, result[Decision](t, env))
	require.Equal(t, []string{"emailed Bob: Expense expense-1 waits for you", "recorded expense-1: rejected by nobody"}, app.Store.Log)
}

func TestExpenseWrongPerson(t *testing.T) {
	env, app := newApp(t)
	var wrong, right answer
	env.RegisterDelayedCallback(func() { env.UpdateWorkflow("approve", "1", &wrong, "Ann") }, time.Minute)
	env.RegisterDelayedCallback(func() { env.UpdateWorkflow("approve", "2", &right, "Bob") }, 2*time.Minute)
	env.ExecuteWorkflow(ApproveExpense, exampleExpense(20))
	require.Equal(t, "WrongPerson", wrong.failureType(t))
	require.NoError(t, right.err)
	require.Equal(t, Decision{"approved", "Bob", false}, result[Decision](t, env))
	require.Equal(t, []string{"recorded expense-1: approved by Bob"}, app.Store.Log)
}

func TestExpenseDecidedTwice(t *testing.T) {
	env, app := newApp(t)
	var first, second answer
	env.RegisterDelayedCallback(func() { env.UpdateWorkflow("approve", "1", &first, "Bob") }, time.Minute)
	env.RegisterDelayedCallback(func() { env.UpdateWorkflow("reject", "2", &second, Rejection{"Bob", "too late"}) }, 2*time.Minute)
	env.ExecuteWorkflow(ApproveExpense, exampleExpense(20))
	require.NoError(t, first.err)
	require.Equal(t, "AlreadyDecided", second.failureType(t))
	require.Equal(t, Decision{"approved", "Bob", false}, result[Decision](t, env))
	require.Equal(t, []string{"recorded expense-1: approved by Bob"}, app.Store.Log)
}

func TestExpenseCanceled(t *testing.T) {
	env, app := newApp(t)
	env.RegisterDelayedCallback(env.CancelWorkflow, time.Hour)
	env.ExecuteWorkflow(ApproveExpense, exampleExpense(20))
	requireCanceled(t, env)
	require.Empty(t, app.Store.Log)
}

func TestExpenseSmall(t *testing.T) {
	env, app := newApp(t)
	env.ExecuteWorkflow(ApproveExpense, exampleExpense(3))
	require.Equal(t, Decision{"approved", "policy", false}, result[Decision](t, env))
	require.Equal(t, []string{"recorded expense-1: approved by policy"}, app.Store.Log)
}
