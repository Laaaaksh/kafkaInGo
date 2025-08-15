package processing

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"time"
)

type Order struct {
	ID      string  `json:"id"`
	UserID  string  `json:"user_id"`
	Amount  float64 `json:"amount"`
	Created string  `json:"created"`
}

var ErrTransient = errors.New("transient")

// Simulate business logic
func HandleOrder(b []byte) error {
	var o Order
	if err := json.Unmarshal(b, &o); err != nil {
		return err
	}
	// Pretend 5% transient failures
	if rand.Float64() < 0.05 {
		return ErrTransient
	}
	// TODO: write to DB, call APIs, etc. Ensure idempotency by using o.ID as a natural key.
	time.Sleep(3 * time.Millisecond)
	fmt.Printf("consumer processed: id=%s user=%s amount=%.2f\n", o.ID, o.UserID, o.Amount)
	return nil
}
