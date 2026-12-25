package config

import (
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/schedule"
)

func TestLoadSchedulerOptions(t *testing.T) {
	for _, setting := range []string{
		"SCHEDULER_TRIGGER_POLL_INTERVAL_MS", "SCHEDULER_TRIGGER_BATCH_SIZE",
		"SCHEDULER_RECONCILE_POLL_INTERVAL_MS", "SCHEDULER_RECONCILE_BATCH_SIZE",
		"SCHEDULER_MISFIRE_GRACE_MS", "SCHEDULER_MAX_SCHEDULES_PER_TENANT",
	} {
		t.Setenv(setting, "")
	}
	if got, err := loadSchedulerOptions(); err != nil || got != schedule.DefaultOptions() || got.MisfireGrace != time.Minute {
		t.Fatalf("defaults: %+v, %v", got, err)
	}

	t.Setenv("SCHEDULER_TRIGGER_POLL_INTERVAL_MS", "75")
	t.Setenv("SCHEDULER_TRIGGER_BATCH_SIZE", "42")
	t.Setenv("SCHEDULER_RECONCILE_POLL_INTERVAL_MS", "125")
	t.Setenv("SCHEDULER_RECONCILE_BATCH_SIZE", "7")
	t.Setenv("SCHEDULER_MISFIRE_GRACE_MS", "150")
	t.Setenv("SCHEDULER_MAX_SCHEDULES_PER_TENANT", "3")
	want := schedule.Options{
		TriggerInterval: 75 * time.Millisecond, TriggerBatchSize: 42,
		ReconcileInterval: 125 * time.Millisecond, ReconcileBatchSize: 7,
		MisfireGrace: 150 * time.Millisecond, MaxPerTenant: 3,
	}
	if got, err := loadSchedulerOptions(); err != nil || got != want {
		t.Fatalf("overrides: %+v, %v", got, err)
	}
	for _, test := range []struct{ name, value string }{
		{"SCHEDULER_TRIGGER_POLL_INTERVAL_MS", "0"},
		{"SCHEDULER_TRIGGER_POLL_INTERVAL_MS", "76"},
		{"SCHEDULER_TRIGGER_BATCH_SIZE", "1001"},
		{"SCHEDULER_RECONCILE_POLL_INTERVAL_MS", "1s"},
		{"SCHEDULER_RECONCILE_BATCH_SIZE", "0"},
		{"SCHEDULER_MISFIRE_GRACE_MS", "149"},
		{"SCHEDULER_MAX_SCHEDULES_PER_TENANT", "many"},
	} {
		t.Run(test.name+"="+test.value, func(t *testing.T) {
			t.Setenv(test.name, test.value)
			if _, err := loadSchedulerOptions(); err == nil {
				t.Fatal("invalid scheduler configuration accepted")
			}
		})
	}
}
