// Package app is a small Temporal application.
package app

type Address struct {
	Street     string `json:"street"`
	City       string `json:"city"`
	PostalCode string `json:"postal_code"`
	Country    string `json:"country"`
}

type Customer struct {
	Name    string  `json:"name"`
	Email   string  `json:"email"`
	Card    string  `json:"card"`
	Address Address `json:"address"`
}

type Line struct {
	SKU      string `json:"sku"`
	Name     string `json:"name"`
	Quantity int    `json:"quantity"`
	Cents    int    `json:"cents"`
}

type Order struct {
	ID       string   `json:"id"`
	Customer Customer `json:"customer"`
	Lines    []Line   `json:"lines"`
	Notes    string   `json:"notes"`
}

type Charge struct {
	ID    string `json:"id"`
	Card  string `json:"card"`
	Cents int    `json:"cents"`
}

type Receipt struct {
	OrderID  string `json:"order_id"`
	Cents    int    `json:"cents"`
	Tracking string `json:"tracking"`
	Emailed  bool   `json:"emailed"`
}

type Subscription struct {
	ID       string   `json:"id"`
	Customer Customer `json:"customer"`
	Plan     string   `json:"plan"`
}

type SubscriptionStatus struct {
	State   string `json:"state"`
	Plan    string `json:"plan"`
	Charges int    `json:"charges"`
}

type Close struct {
	Month   string   `json:"month"`
	Regions []string `json:"regions"`
}

type Region struct {
	Month string `json:"month"`
	Name  string `json:"name"`
}

type Summary struct {
	Cents  int      `json:"cents"`
	Failed []string `json:"failed"`
}

type Row struct {
	Account string `json:"account"`
	Text    string `json:"text"`
	Cents   int    `json:"cents"`
}

type Part struct {
	Number int   `json:"number"`
	Rows   []Row `json:"rows"`
}

type Import struct {
	ID    string `json:"id"`
	Parts []Part `json:"parts"`
}

type PartResult struct {
	Number int `json:"number"`
	Rows   int `json:"rows"`
	Cents  int `json:"cents"`
}

type Merge struct {
	ImportID string       `json:"import_id"`
	Parts    []PartResult `json:"parts"`
}

type ImportResult struct {
	Parts []int `json:"parts"`
	Rows  int   `json:"rows"`
	Cents int   `json:"cents"`
}

type Item struct {
	Text  string `json:"text"`
	Cents int    `json:"cents"`
}

type Expense struct {
	ID       string `json:"id"`
	Employee string `json:"employee"`
	Items    []Item `json:"items"`
}

type Rejection struct {
	By     string `json:"by"`
	Reason string `json:"reason"`
}

type Decision struct {
	State    string `json:"state"`
	By       string `json:"by"`
	Reminded bool   `json:"reminded"`
}

type Record struct {
	Subject string `json:"subject"`
	Text    string `json:"text"`
}

type Email struct {
	To      string `json:"to"`
	Subject string `json:"subject"`
	Body    string `json:"body"`
}
