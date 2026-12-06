// Package dispatch manages durable task-ready publication obligations.
package dispatch

type Publication struct {
	DispatchID    string
	TaskID        string
	TaskType      string
	ReservationID string
}

// TaskReadyNotification identifies committed work for a compatible worker.
type TaskReadyNotification struct {
	DispatchID string
	TaskID     string
	TaskType   string
}
