package app

import (
	"context"
	"fmt"
	"sync"

	"go.temporal.io/sdk/temporal"
)

// Store stands for the database and the other services of a real program. Log
// has everything that was done, in order.
type Store struct {
	mu        sync.Mutex
	Stock     map[string]int
	Reserved  map[string]map[string]int
	Charged   map[string]int
	Sales     map[string]int
	Approvers map[string]string
	Log       []string
}

func NewStore() *Store {
	stock := map[string]int{}
	for n := 1; n <= 20; n++ {
		stock[fmt.Sprintf("sku-%02d", n)] = 100
	}
	return &Store{
		Stock:     stock,
		Reserved:  map[string]map[string]int{},
		Charged:   map[string]int{},
		Sales:     map[string]int{"north": 1100, "south": 2200, "east": 3300, "west": 4400, "online": 5500},
		Approvers: map[string]string{"Ann": "Bob"},
	}
}

func (s *Store) note(format string, args ...any) { s.Log = append(s.Log, fmt.Sprintf(format, args...)) }

// Activities work on a store.
type Activities struct{ Store *Store }

func (a *Activities) ReserveStock(ctx context.Context, order Order) error {
	a.Store.mu.Lock()
	defer a.Store.mu.Unlock()
	for _, line := range order.Lines {
		if a.Store.Stock[line.SKU] < line.Quantity {
			return temporal.NewNonRetryableApplicationError(line.SKU+" is out of stock", "OutOfStock", nil)
		}
	}
	reserved := map[string]int{}
	for _, line := range order.Lines {
		a.Store.Stock[line.SKU] -= line.Quantity
		reserved[line.SKU] = line.Quantity
	}
	a.Store.Reserved[order.ID] = reserved
	a.Store.note("reserved %s", order.ID)
	return nil
}

func (a *Activities) ReleaseStock(ctx context.Context, orderID string) error {
	a.Store.mu.Lock()
	defer a.Store.mu.Unlock()
	for sku, quantity := range a.Store.Reserved[orderID] {
		a.Store.Stock[sku] += quantity
	}
	delete(a.Store.Reserved, orderID)
	a.Store.note("released %s", orderID)
	return nil
}

func (a *Activities) ChargeCard(ctx context.Context, charge Charge) error {
	a.Store.mu.Lock()
	defer a.Store.mu.Unlock()
	if charge.Card == "declined" {
		return temporal.NewNonRetryableApplicationError("the card was declined", "CardDeclined", nil)
	}
	if _, done := a.Store.Charged[charge.ID]; !done {
		a.Store.Charged[charge.ID] = charge.Cents
		a.Store.note("charged %s %d", charge.ID, charge.Cents)
	}
	return nil
}

func (a *Activities) RefundCard(ctx context.Context, chargeID string) error {
	a.Store.mu.Lock()
	defer a.Store.mu.Unlock()
	cents := a.Store.Charged[chargeID]
	delete(a.Store.Charged, chargeID)
	a.Store.note("refunded %s %d", chargeID, cents)
	return nil
}

func (a *Activities) CreateShipment(ctx context.Context, order Order) (string, error) {
	a.Store.mu.Lock()
	defer a.Store.mu.Unlock()
	a.Store.note("shipped %s to %s", order.ID, order.Customer.Address.City)
	return "track-" + order.ID, nil
}

func (a *Activities) SendEmail(ctx context.Context, email Email) error {
	a.Store.mu.Lock()
	defer a.Store.mu.Unlock()
	a.Store.note("emailed %s: %s", email.To, email.Subject)
	return nil
}

func (a *Activities) BuildReport(ctx context.Context, region Region) (int, error) {
	a.Store.mu.Lock()
	defer a.Store.mu.Unlock()
	a.Store.note("reported %s", region.Name)
	return a.Store.Sales[region.Name], nil
}

func (a *Activities) ProcessPart(ctx context.Context, part Part) (PartResult, error) {
	a.Store.mu.Lock()
	defer a.Store.mu.Unlock()
	a.Store.note("processed %d", part.Number)
	result := PartResult{Number: part.Number, Rows: len(part.Rows)}
	for _, row := range part.Rows {
		result.Cents += row.Cents
	}
	return result, nil
}

func (a *Activities) MergeParts(ctx context.Context, merge Merge) (ImportResult, error) {
	a.Store.mu.Lock()
	defer a.Store.mu.Unlock()
	a.Store.note("merged %s", merge.ImportID)
	var result ImportResult
	for _, part := range merge.Parts {
		result.Parts = append(result.Parts, part.Number)
		result.Rows += part.Rows
		result.Cents += part.Cents
	}
	return result, nil
}

func (a *Activities) FindApprover(ctx context.Context, employee string) (string, error) {
	a.Store.mu.Lock()
	defer a.Store.mu.Unlock()
	return a.Store.Approvers[employee], nil
}

func (a *Activities) RecordDecision(ctx context.Context, record Record) error {
	a.Store.mu.Lock()
	defer a.Store.mu.Unlock()
	a.Store.note("recorded %s: %s", record.Subject, record.Text)
	return nil
}
