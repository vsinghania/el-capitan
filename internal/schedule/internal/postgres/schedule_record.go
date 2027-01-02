package postgres

import (
	"time"

	"github.com/vsinghania/el-capitan/internal/schedule"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
)

type scheduleRecord struct {
	ID                  string
	TenantID            tenant.TenantID
	Name                string
	CreationFingerprint string
	DefinitionName      string
	WorkflowVersion     *int64
	Input               []byte
	ScheduleType        schedule.Type
	CronExpression      *string
	Timezone            *string
	OverlapPolicy       *schedule.OverlapPolicy
	MisfirePolicy       *schedule.MisfirePolicy
	IntervalMS          *int64
	InitialDelayMS      *int64
	RunAt               *time.Time
	Status              schedule.Status
	StartsAt            *time.Time
	EndsAt              *time.Time
	ActivatedAt         *time.Time
	NextRunAt           *time.Time
	LastRunID           *string
	LastError           *schedule.FailureCode
	RetryAt             *time.Time
	TriggerFailureCount int64
	CreatedAt           time.Time
	UpdatedAt           time.Time
}

func (row scheduleRecord) schedule() schedule.Schedule {
	return schedule.Schedule{
		Key:        schedule.Key{TenantID: row.TenantID, ID: row.ID},
		Name:       row.Name,
		Definition: workflowrun.DefinitionReference{Name: row.DefinitionName, Version: valueOrZero(row.WorkflowVersion)},
		Input:      row.Input,
		Type:       row.ScheduleType,
		Cron: schedule.CronTiming{
			Expression: valueOrZero(row.CronExpression),
			Timezone:   valueOrZero(row.Timezone),
			Overlap:    valueOrZero(row.OverlapPolicy),
			Misfire:    valueOrZero(row.MisfirePolicy),
		},
		Interval: schedule.IntervalTiming{
			Every:        time.Duration(valueOrZero(row.IntervalMS)) * time.Millisecond,
			InitialDelay: time.Duration(valueOrZero(row.InitialDelayMS)) * time.Millisecond,
		},
		RunAt:        utc(row.RunAt),
		Status:       row.Status,
		StartsAt:     utc(row.StartsAt),
		EndsAt:       utc(row.EndsAt),
		ActivatedAt:  utc(row.ActivatedAt),
		NextRunAt:    utc(row.NextRunAt),
		LastRunID:    valueOrZero(row.LastRunID),
		LastError:    valueOrZero(row.LastError),
		RetryAt:      utc(row.RetryAt),
		FailureCount: row.TriggerFailureCount,
		CreatedAt:    row.CreatedAt.UTC(),
		UpdatedAt:    row.UpdatedAt.UTC(),
	}
}

// mutableColumns are the values a transition may change.
func mutableColumns(item schedule.Schedule) map[string]any {
	columns := map[string]any{
		"name":                  item.Name,
		"workflow_version":      nullIfZero(item.Definition.Version),
		"input":                 string(item.Input),
		"status":                item.Status,
		"starts_at":             item.StartsAt,
		"ends_at":               item.EndsAt,
		"activated_at":          item.ActivatedAt,
		"next_run_at":           item.NextRunAt,
		"last_run_id":           nullIfZero(item.LastRunID),
		"last_error":            nullIfZero(item.LastError),
		"retry_at":              item.RetryAt,
		"trigger_failure_count": item.FailureCount,
		"updated_at":            item.UpdatedAt,
	}
	switch item.Type {
	case schedule.TypeCron:
		columns["cron_expression"] = item.Cron.Expression
		columns["timezone"] = item.Cron.Timezone
		columns["overlap_policy"] = item.Cron.Overlap
		columns["misfire_policy"] = item.Cron.Misfire
	case schedule.TypeInterval:
		columns["interval_ms"] = item.Interval.Every.Milliseconds()
		columns["initial_delay_ms"] = item.Interval.InitialDelay.Milliseconds()
	case schedule.TypeOnce:
		columns["run_at"] = item.RunAt
	}
	return columns
}

func valueOrZero[T any](value *T) T {
	if value == nil {
		var zero T
		return zero
	}
	return *value
}

func nullIfZero[T comparable](value T) *T {
	var zero T
	if value == zero {
		return nil
	}
	return &value
}

func utc(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	return new(value.UTC())
}
