// Package bench has an order that must never end half done, whatever happens
// on the way.
package bench

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

type Line struct{ SKU, Quantity, Cents int }

type Order struct {
	ID    string
	Lines []Line
}

type Charge struct {
	OrderID string
	Cents   int
}

// Trouble is what goes wrong with an activity: its first Attempts attempts
// fail, either before they do anything or after their work, when only the reply
// is lost. If it is Refused, it fails for good, before it does anything.
type Trouble struct {
	Attempts  int
	AfterWork bool
	Refused   bool
}

// Shop is the store, the payment provider and the carrier of one order. Every
// operation can be repeated. One that is undone can't be done afterward.
type Shop struct {
	mu        sync.Mutex
	trouble   map[string]Trouble
	stock     [20]int
	reserved  []Line
	charges   []int
	refunded  int
	shipments int
	recalled  int
	emails    int
	closed    map[string]bool
}

func NewShop(trouble map[string]Trouble) *Shop {
	shop := &Shop{trouble: trouble, closed: map[string]bool{}}
	for sku := range shop.stock {
		shop.stock[sku] = 100
	}
	return shop
}

func (s *Shop) meet(ctx context.Context, name string, work func()) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	trouble := s.trouble[name]
	if trouble.Refused {
		return temporal.NewNonRetryableApplicationError(name+" was refused", "Refused", nil)
	}
	fails := int(activity.GetInfo(ctx).Attempt) <= trouble.Attempts
	if !fails || trouble.AfterWork {
		work()
	}
	if fails {
		return errors.New(name + " failed")
	}
	return nil
}

// Activities are those of all orders. Each order has a shop of its own.
type Activities struct {
	shop func(orderID string) *Shop
	byID sync.Map
}

func (a *Activities) find(orderID string) *Shop {
	shop, _ := a.byID.Load(orderID)
	return shop.(*Shop)
}

func (a *Activities) ReserveStock(ctx context.Context, order Order) error {
	s := a.shop(order.ID)
	return s.meet(ctx, "reserve", func() {
		if !s.closed["reserve"] && s.reserved == nil {
			s.reserved = order.Lines
			for _, line := range order.Lines {
				s.stock[line.SKU] -= line.Quantity
			}
		}
	})
}

func (a *Activities) ReleaseStock(ctx context.Context, orderID string) error {
	s := a.shop(orderID)
	return s.meet(ctx, "release", func() {
		s.closed["reserve"] = true
		for _, line := range s.reserved {
			s.stock[line.SKU] += line.Quantity
		}
		s.reserved = nil
	})
}

func (a *Activities) ChargeCard(ctx context.Context, charge Charge) error {
	s := a.shop(charge.OrderID)
	return s.meet(ctx, "charge", func() {
		if !s.closed["charge"] && len(s.charges) == 0 {
			s.charges = append(s.charges, charge.Cents)
		}
	})
}

func (a *Activities) RefundCard(ctx context.Context, orderID string) error {
	s := a.shop(orderID)
	return s.meet(ctx, "refund", func() {
		s.closed["charge"] = true
		s.refunded = 0
		for _, cents := range s.charges {
			s.refunded += cents
		}
	})
}

func (a *Activities) ShipParcel(ctx context.Context, orderID string) error {
	s := a.shop(orderID)
	return s.meet(ctx, "ship", func() {
		if !s.closed["ship"] && s.shipments == 0 {
			s.shipments++
		}
	})
}

func (a *Activities) RecallParcel(ctx context.Context, orderID string) error {
	s := a.shop(orderID)
	return s.meet(ctx, "recall", func() {
		s.closed["ship"] = true
		s.recalled = s.shipments
	})
}

func (a *Activities) SendEmail(ctx context.Context, orderID string) error {
	s := a.shop(orderID)
	return s.meet(ctx, "email", func() { s.emails++ })
}

// To name the activities in the workflow, as the SDK's samples do.
var activities *Activities

// FulfillOrder reserves, charges, waits an hour in which the customer can
// cancel, and ships. If it fails or is canceled before it knows that the parcel
// is on its way, it undoes each step that it has begun, the last one first.
func FulfillOrder(ctx workflow.Context, order Order) (end string, err error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		// A carrier or a payment provider that is down stays down for a while.
		RetryPolicy: &temporal.RetryPolicy{InitialInterval: time.Minute, MaximumInterval: 100 * time.Minute},
	})
	cents := 0
	for _, line := range order.Lines {
		cents += line.Quantity * line.Cents
	}
	var undo []any
	steps := func() error {
		undo = append(undo, activities.ReleaseStock)
		if err := workflow.ExecuteActivity(ctx, activities.ReserveStock, order).Get(ctx, nil); err != nil {
			return err
		}
		undo = append(undo, activities.RefundCard)
		if err := workflow.ExecuteActivity(ctx, activities.ChargeCard, Charge{order.ID, cents}).Get(ctx, nil); err != nil {
			return err
		}
		if err := workflow.Sleep(ctx, time.Hour); err != nil {
			return err
		}
		undo = append(undo, activities.RecallParcel)
		return workflow.ExecuteActivity(ctx, activities.ShipParcel, order.ID).Get(ctx, nil)
	}
	if failed := steps(); failed != nil {
		detached, _ := workflow.NewDisconnectedContext(ctx)
		for i := len(undo) - 1; i >= 0; i-- {
			if err := workflow.ExecuteActivity(detached, undo[i], order.ID).Get(detached, nil); err != nil {
				return "", err
			}
		}
		if temporal.IsCanceledError(failed) {
			return "canceled", nil
		}
		return "failed", nil
	}
	_ = workflow.ExecuteActivity(ctx, activities.SendEmail, order.ID).Get(ctx, nil)
	return "shipped", nil
}
