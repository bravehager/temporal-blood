package app

import (
	"errors"
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// To name the activities in workflows, as the SDK's samples do.
var activities *Activities

var prices = map[string]int{"basic": 900, "pro": 2900, "team": 4900}

// PlaceOrder reserves, charges, waits an hour in which the customer can cancel,
// and ships. If it fails or is canceled before it has shipped, it undoes what
// it did, the last step first.
func PlaceOrder(ctx workflow.Context, order Order) (receipt Receipt, err error) {
	if len(order.Lines) == 0 {
		return Receipt{}, temporal.NewNonRetryableApplicationError("the order is empty", "InvalidOrder", nil)
	}
	cents := 0
	for _, line := range order.Lines {
		cents += line.Quantity * line.Cents
	}
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
	shipped := false
	undo := func(step any) {
		if err == nil || shipped {
			return
		}
		detached, _ := workflow.NewDisconnectedContext(ctx)
		if failed := workflow.ExecuteActivity(detached, step, order.ID).Get(detached, nil); failed != nil {
			err = errors.Join(err, failed)
		}
	}
	if err := workflow.ExecuteActivity(ctx, activities.ReserveStock, order).Get(ctx, nil); err != nil {
		return Receipt{}, err
	}
	defer undo(activities.ReleaseStock)
	charge := Charge{ID: order.ID, Card: order.Customer.Card, Cents: cents}
	if err := workflow.ExecuteActivity(ctx, activities.ChargeCard, charge).Get(ctx, nil); err != nil {
		return Receipt{}, err
	}
	defer undo(activities.RefundCard)
	if err := workflow.Sleep(ctx, time.Hour); err != nil {
		return Receipt{}, err
	}
	var tracking string
	shipping := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout:    10 * time.Second,
		ScheduleToCloseTimeout: 10 * time.Minute,
	})
	if err := workflow.ExecuteActivity(shipping, activities.CreateShipment, order).Get(ctx, &tracking); err != nil {
		return Receipt{}, err
	}
	shipped = true
	mailing := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 3},
	})
	email := Email{To: order.Customer.Email, Subject: "Your order " + order.ID, Body: fmt.Sprintf("%s: %d cents", tracking, cents)}
	failed := workflow.ExecuteActivity(mailing, activities.SendEmail, email).Get(ctx, nil)
	if temporal.IsCanceledError(failed) {
		return Receipt{}, failed
	}
	return Receipt{OrderID: order.ID, Cents: cents, Tracking: tracking, Emailed: failed == nil}, nil
}

// Subscribe has two weeks of trial, then twelve payments, one for each month.
func Subscribe(ctx workflow.Context, subscription Subscription) (SubscriptionStatus, error) {
	status := SubscriptionStatus{State: "trial", Plan: subscription.Plan}
	canceled := false
	if err := workflow.SetQueryHandler(ctx, "current_status", func() (SubscriptionStatus, error) { return status, nil }); err != nil {
		return status, err
	}
	plans, cancels := workflow.GetSignalChannel(ctx, "change_plan"), workflow.GetSignalChannel(ctx, "cancel_subscription")
	workflow.Go(ctx, func(ctx workflow.Context) {
		for {
			workflow.NewSelector(ctx).
				AddReceive(plans, func(c workflow.ReceiveChannel, _ bool) { c.Receive(ctx, &status.Plan) }).
				AddReceive(cancels, func(c workflow.ReceiveChannel, _ bool) { c.Receive(ctx, nil); canceled = true }).
				Select(ctx)
		}
	})
	canceledWithin := func(d time.Duration) (bool, error) {
		return workflow.AwaitWithTimeout(ctx, d, func() bool { return canceled })
	}
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
	if done, err := canceledWithin(14 * 24 * time.Hour); done || err != nil {
		status.State = "canceled"
		return status, err
	}
	status.State = "active"
	for month := 1; month <= 12; month++ {
		charge := Charge{ID: fmt.Sprintf("%s-%d", subscription.ID, month), Card: subscription.Customer.Card, Cents: prices[status.Plan]}
		if err := workflow.ExecuteActivity(ctx, activities.ChargeCard, charge).Get(ctx, nil); temporal.IsCanceledError(err) {
			return status, err
		} else if err != nil {
			status.State = "unpaid"
			return status, nil
		}
		status.Charges++
		if done, err := canceledWithin(30 * 24 * time.Hour); done || err != nil {
			status.State = "canceled"
			return status, err
		}
	}
	status.State = "completed"
	return status, nil
}

// CloseRegion waits an hour for late sales, then reports what a region sold.
func CloseRegion(ctx workflow.Context, region Region) (cents int, err error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
	defer func() {
		if temporal.IsCanceledError(err) {
			detached, _ := workflow.NewDisconnectedContext(ctx)
			record := Record{Subject: region.Name, Text: "canceled"}
			if failed := workflow.ExecuteActivity(detached, activities.RecordDecision, record).Get(detached, nil); failed != nil {
				err = errors.Join(err, failed)
			}
		}
	}()
	if err := workflow.Sleep(ctx, time.Hour); err != nil {
		return 0, err
	}
	err = workflow.ExecuteActivity(ctx, activities.BuildReport, region).Get(ctx, &cents)
	return cents, err
}

// CloseMonth closes every region at once, and mails a summary.
func CloseMonth(ctx workflow.Context, month Close) (Summary, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
	var children []workflow.ChildWorkflowFuture
	for _, name := range month.Regions {
		child := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			WorkflowID:          workflow.GetInfo(ctx).WorkflowExecution.ID + "-" + name,
			WaitForCancellation: true,
		})
		children = append(children, workflow.ExecuteChildWorkflow(child, CloseRegion, Region{Month: month.Month, Name: name}))
	}
	summary := Summary{Failed: []string{}}
	var canceled error
	for i, child := range children {
		var cents int
		if err := child.Get(ctx, &cents); temporal.IsCanceledError(err) {
			canceled = err
		} else if err != nil {
			summary.Failed = append(summary.Failed, month.Regions[i])
		}
		summary.Cents += cents
	}
	if canceled != nil {
		return Summary{}, canceled
	}
	if len(month.Regions) > 0 && len(summary.Failed) == len(month.Regions) {
		return Summary{}, temporal.NewNonRetryableApplicationError("no region could be closed", "NothingClosed", nil)
	}
	email := Email{To: "books@example.com", Subject: month.Month + " is closed", Body: fmt.Sprintf("%d cents", summary.Cents)}
	return summary, workflow.ExecuteActivity(ctx, activities.SendEmail, email).Get(ctx, nil)
}

// ImportRows processes all parts at once, and merges them in their order.
func ImportRows(ctx workflow.Context, job Import) (ImportResult, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout:    10 * time.Second,
		ScheduleToCloseTimeout: 10 * time.Minute,
	})
	var processing []workflow.Future
	for _, part := range job.Parts {
		processing = append(processing, workflow.ExecuteActivity(ctx, activities.ProcessPart, part))
	}
	merge := Merge{ImportID: job.ID, Parts: make([]PartResult, len(processing))}
	for i, part := range processing {
		if err := part.Get(ctx, &merge.Parts[i]); err != nil {
			return ImportResult{}, err
		}
	}
	var result ImportResult
	err := workflow.ExecuteActivity(ctx, activities.MergeParts, merge).Get(ctx, &result)
	return result, err
}

// ApproveExpense asks for a decision, with a reminder after a day. After three
// days without one, the expense is rejected.
func ApproveExpense(ctx workflow.Context, expense Expense) (Decision, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
	var approver string
	var decision *Decision
	checkOpen := func() error {
		if decision != nil {
			return temporal.NewApplicationError("already "+decision.State, "AlreadyDecided")
		}
		return nil
	}
	decide := func(ctx workflow.Context, state, by string) error {
		if err := workflow.Await(ctx, func() bool { return approver != "" }); err != nil {
			return err
		}
		if by != approver {
			return temporal.NewApplicationError(by+" can't decide this", "WrongPerson")
		}
		decision = &Decision{State: state, By: by}
		return nil
	}
	if err := workflow.SetUpdateHandlerWithOptions(ctx, "approve",
		func(ctx workflow.Context, by string) error { return decide(ctx, "approved", by) },
		workflow.UpdateHandlerOptions{Validator: func(string) error { return checkOpen() }}); err != nil {
		return Decision{}, err
	}
	if err := workflow.SetUpdateHandlerWithOptions(ctx, "reject",
		func(ctx workflow.Context, rejection Rejection) error { return decide(ctx, "rejected", rejection.By) },
		workflow.UpdateHandlerOptions{Validator: func(Rejection) error { return checkOpen() }}); err != nil {
		return Decision{}, err
	}
	cents := 0
	for _, item := range expense.Items {
		cents += item.Cents
	}
	reminded := false
	if cents < 5000 {
		decision = &Decision{State: "approved", By: "policy"}
	} else {
		if err := workflow.ExecuteActivity(ctx, activities.FindApprover, expense.Employee).Get(ctx, &approver); err != nil {
			return Decision{}, err
		}
		decided := func() bool { return decision != nil }
		inTime, err := workflow.AwaitWithTimeout(ctx, 24*time.Hour, decided)
		if err != nil {
			return Decision{}, err
		}
		if !inTime {
			reminded = true
			email := Email{To: approver, Subject: "Expense " + expense.ID + " waits for you", Body: "Please decide within two days"}
			if err := workflow.ExecuteActivity(ctx, activities.SendEmail, email).Get(ctx, nil); err != nil {
				return Decision{}, err
			}
			if inTime, err = workflow.AwaitWithTimeout(ctx, 48*time.Hour, decided); err != nil {
				return Decision{}, err
			} else if !inTime {
				decision = &Decision{State: "rejected", By: "nobody"}
			}
		}
	}
	decision.Reminded = reminded
	record := Record{Subject: expense.ID, Text: decision.State + " by " + decision.By}
	if err := workflow.ExecuteActivity(ctx, activities.RecordDecision, record).Get(ctx, nil); err != nil {
		return Decision{}, err
	}
	// Paid with the next batch.
	return *decision, workflow.Sleep(ctx, time.Hour)
}
