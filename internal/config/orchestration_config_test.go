package config

import (
	"testing"
	"time"

	"github.com/vsinghania/workflow-engine/internal/orchestration"
)

func TestLoadOrchestrationOptions(t *testing.T) {
	for _, setting := range []string{
		"ORCHESTRATION_POLL_INTERVAL_MS", "ORCHESTRATION_BATCH_SIZE",
		"ORCHESTRATION_RETRY_BASE_MS", "ORCHESTRATION_RETRY_CAP_MS",
	} {
		t.Setenv(setting, "")
	}
	if got, err := loadOrchestrationOptions(); err != nil || got != orchestration.DefaultOptions() {
		t.Fatalf("defaults: %+v, %v", got, err)
	}

	t.Setenv("ORCHESTRATION_POLL_INTERVAL_MS", "75")
	t.Setenv("ORCHESTRATION_BATCH_SIZE", "42")
	t.Setenv("ORCHESTRATION_RETRY_BASE_MS", "20")
	t.Setenv("ORCHESTRATION_RETRY_CAP_MS", "100")
	want := orchestration.Options{PollInterval: 75 * time.Millisecond, BatchSize: 42,
		RetryBase: 20 * time.Millisecond, RetryCap: 100 * time.Millisecond}
	if got, err := loadOrchestrationOptions(); err != nil || got != want {
		t.Fatalf("overrides: %+v, %v", got, err)
	}
	for _, test := range []struct{ name, value string }{
		{"ORCHESTRATION_POLL_INTERVAL_MS", "0"},
		{"ORCHESTRATION_POLL_INTERVAL_MS", "250ms"},
		{"ORCHESTRATION_BATCH_SIZE", "1001"},
		{"ORCHESTRATION_RETRY_BASE_MS", "-1"},
		{"ORCHESTRATION_RETRY_CAP_MS", "19"},
		{"ORCHESTRATION_RETRY_CAP_MS", "99999999999999999"},
	} {
		t.Run(test.name+"="+test.value, func(t *testing.T) {
			t.Setenv(test.name, test.value)
			if _, err := loadOrchestrationOptions(); err == nil {
				t.Fatal("invalid orchestration configuration accepted")
			}
		})
	}
}
