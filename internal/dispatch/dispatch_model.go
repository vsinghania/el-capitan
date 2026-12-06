// Package dispatch manages durable task-ready publication obligations.
package dispatch

type Publication struct {
	ID            string
	TaskID        string
	Type          string
	ReservationID string
}
