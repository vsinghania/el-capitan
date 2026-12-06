// Package dispatch manages durable task-ready publication obligations.
package dispatch

type Publication struct {
	DispatchID    string
	TaskID        string
	TaskType      string
	ReservationID string
}
