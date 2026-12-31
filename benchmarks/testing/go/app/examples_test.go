package app

import (
	"fmt"
	"strings"
)

// Inputs of a few kilobytes of JSON.

func exampleCustomer(card string) Customer {
	return Customer{Name: "Ann Lee", Email: "ann@example.com", Card: card, Address: Address{"12 Long Road", "Leeds", "LS1 4AP", "GB"}}
}

func exampleOrder() Order {
	order := Order{ID: "order-1", Customer: exampleCustomer("4242"), Notes: strings.Repeat("Please leave it with the neighbors at number 14. ", 10)}
	for n := 1; n <= 20; n++ {
		name := fmt.Sprintf("Item %d of the spring catalog, boxed", n)
		order.Lines = append(order.Lines, Line{SKU: fmt.Sprintf("sku-%02d", n), Name: name, Quantity: n%3 + 1, Cents: n * 100})
	}
	return order
}

func exampleSubscription(card string) Subscription {
	return Subscription{ID: "sub-1", Customer: exampleCustomer(card), Plan: "basic"}
}

func exampleImport(parts int) Import {
	job := Import{ID: "import-1"}
	for n := 1; n <= parts; n++ {
		part := Part{Number: n}
		for i := 1; i <= 8; i++ {
			part.Rows = append(part.Rows, Row{fmt.Sprintf("account-%d-%d", n, i), fmt.Sprintf("Transfer %d of part %d", i, n), n*10 + i})
		}
		job.Parts = append(job.Parts, part)
	}
	return job
}

func exampleExpense(items int) Expense {
	expense := Expense{ID: "expense-1", Employee: "Ann"}
	for n := 1; n <= items; n++ {
		expense.Items = append(expense.Items, Item{fmt.Sprintf("Train ticket %d, second class, with a seat", n), 1000 + n})
	}
	return expense
}
