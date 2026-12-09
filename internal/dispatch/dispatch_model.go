// Package dispatch manages durable task-ready publication obligations.
package dispatch

import "github.com/vsinghania/workflow-engine/internal/tenant"

type Publication struct {
	DispatchID          string
	TaskID              string
	DefinitionVersionID string
	TenantID            tenant.TenantID
	ReservationID       string
}

// TaskReadyNotification identifies committed work for a compatible worker.
type TaskReadyNotification struct {
	DispatchID          string
	TaskID              string
	DefinitionVersionID string
	TenantID            tenant.TenantID
}
