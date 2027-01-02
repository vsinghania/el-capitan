package schedules

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/vsinghania/el-capitan/internal/schedule"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
)

type scheduleSummaryResponse struct {
	ID             string                 `json:"id"`
	Name           string                 `json:"name"`
	Definition     definitionReference    `json:"definition"`
	Type           schedule.Type          `json:"type"`
	CronExpression string                 `json:"cron_expression,omitempty"`
	Timezone       string                 `json:"timezone,omitempty"`
	OverlapPolicy  schedule.OverlapPolicy `json:"overlap_policy,omitempty"`
	MisfirePolicy  schedule.MisfirePolicy `json:"misfire_policy,omitempty"`
	Interval       string                 `json:"interval,omitempty"`
	InitialDelay   string                 `json:"initial_delay,omitempty"`
	RunAt          *time.Time             `json:"run_at,omitempty"`
	Status         schedule.Status        `json:"status"`
	StartsAt       *time.Time             `json:"starts_at,omitempty"`
	EndsAt         *time.Time             `json:"ends_at,omitempty"`
	NextRunAt      *time.Time             `json:"next_run_at,omitempty"`
	LastRunID      string                 `json:"last_run_id,omitempty"`
	LastError      schedule.FailureCode   `json:"last_error,omitempty"`
	CreatedAt      time.Time              `json:"created_at"`
	UpdatedAt      time.Time              `json:"updated_at"`
}

type scheduleResponse struct {
	scheduleSummaryResponse
	Input json.RawMessage `json:"input"`
}

type schedulePageResponse struct {
	Items       []scheduleSummaryResponse `json:"items"`
	NextAfterID string                    `json:"next_after_id,omitempty"`
}

func describe(item schedule.Schedule) scheduleResponse {
	return scheduleResponse{scheduleSummaryResponse: summarize(item), Input: item.Input}
}

func summarize(item schedule.Schedule) scheduleSummaryResponse {
	response := scheduleSummaryResponse{
		ID:             item.ID,
		Name:           item.Name,
		Definition:     definitionReference{Name: item.Definition.Name},
		Type:           item.Type,
		CronExpression: item.Cron.Expression,
		Timezone:       item.Cron.Timezone,
		OverlapPolicy:  item.Cron.Overlap,
		MisfirePolicy:  item.Cron.Misfire,
		RunAt:          item.RunAt,
		Status:         item.Status,
		StartsAt:       item.StartsAt,
		EndsAt:         item.EndsAt,
		NextRunAt:      item.PlannedRunAt(),
		LastRunID:      item.LastRunID,
		LastError:      item.LastError,
		CreatedAt:      item.CreatedAt,
		UpdatedAt:      item.UpdatedAt,
	}
	if item.Definition.Version != workflowrun.LatestVersion {
		response.Definition.Version = &item.Definition.Version
	}
	if item.Type == schedule.TypeInterval {
		response.Interval = formatDuration(item.Interval.Every)
		response.InitialDelay = formatDuration(item.Interval.InitialDelay)
	}
	return response
}

// formatDuration drops the zero units that time.Duration prints, so "30m"
// reads back as "30m" rather than "30m0s".
func formatDuration(duration time.Duration) string {
	text := duration.String()
	if strings.HasSuffix(text, "m0s") {
		text = strings.TrimSuffix(text, "0s")
	}
	if strings.HasSuffix(text, "h0m") {
		text = strings.TrimSuffix(text, "0m")
	}
	return text
}

func writeJSON(writer http.ResponseWriter, status int, body any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.Header().Set("Cache-Control", "no-store")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(body)
}

type errorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type errorResponse struct {
	Error errorDetail `json:"error"`
}
