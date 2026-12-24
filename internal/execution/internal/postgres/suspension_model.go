package postgres

import (
	"time"

	"github.com/vsinghania/el-capitan/internal/execution"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

type suspensionRecord struct {
	ID                              string
	TenantID                        tenant.TenantID
	TaskID                          string
	AttemptID                       string
	SuspensionNumber                int
	CheckpointRevision              int64
	CheckpointSnapshot              []byte
	Request                         []byte
	ResumeInputSchema               []byte
	SuspendedAt                     time.Time
	ExpiresAt                       *time.Time
	Status                          string
	ResumeInput                     []byte
	ResumedAt                       *time.Time
	ResumeOperationKey              string
	ResumeOperationFingerprint      string
	ResumeDispatchID                string
	ResumeInputAcknowledgedAt       *time.Time
	TerminatedAt                    *time.Time
	TerminationReason               string
	TerminationOperationKey         string
	TerminationOperationFingerprint string
	ExpiredAt                       *time.Time
}

func (suspensionRecord) TableName() string { return "task_suspensions" }

func (record suspensionRecord) summary() execution.SuspensionSummary {
	return execution.SuspensionSummary{
		ID: record.ID, AttemptID: record.AttemptID, Number: record.SuspensionNumber, Status: record.Status,
		CheckpointRevision: record.CheckpointRevision, SuspendedAt: record.SuspendedAt, ExpiresAt: record.ExpiresAt,
		ResumedAt: record.ResumedAt, AcknowledgedAt: record.ResumeInputAcknowledgedAt,
		TerminatedAt: record.TerminatedAt, ExpiredAt: record.ExpiredAt,
	}
}

func (record suspensionRecord) history() execution.SuspensionHistory {
	return execution.SuspensionHistory{
		SuspensionSummary: record.summary(), Checkpoint: record.CheckpointSnapshot, Request: record.Request,
		ResumeInputSchema: record.ResumeInputSchema, ResumeInput: record.ResumeInput, TerminationReason: record.TerminationReason,
	}
}

func (record suspensionRecord) canTransition(lockedTask taskSnapshot, now time.Time) bool {
	return lockedTask.Status == "suspended" && lockedTask.ActiveSuspensionID == record.ID && record.Status == "waiting" &&
		!lockedTask.deadlineElapsed(now) && (record.ExpiresAt == nil || now.Before(*record.ExpiresAt))
}
