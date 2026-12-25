package config

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/vsinghania/el-capitan/internal/schedule"
)

func loadScheduleServiceOptions() (schedule.ServiceOptions, error) {
	options := schedule.DefaultServiceOptions()
	if err := overrideCount("SCHEDULER_MAX_SCHEDULES_PER_TENANT", &options.MaxPerTenant); err != nil {
		return options, err
	}
	return options, options.Validate()
}

func loadSchedulerOptions() (schedule.SchedulerOptions, error) {
	options := schedule.DefaultSchedulerOptions()
	for _, setting := range []struct {
		name   string
		target *time.Duration
	}{
		{"SCHEDULER_TRIGGER_POLL_INTERVAL_MS", &options.TriggerInterval},
		{"SCHEDULER_RECONCILE_POLL_INTERVAL_MS", &options.ReconcileInterval},
		{"SCHEDULER_MISFIRE_GRACE_MS", &options.MisfireGrace},
	} {
		value := os.Getenv(setting.name)
		if value == "" {
			continue
		}
		milliseconds, err := strconv.ParseInt(value, 10, 64)
		if err != nil || milliseconds < 1 || milliseconds > (24*time.Hour).Milliseconds() {
			return options, fmt.Errorf("%s must be an integer between 1 and 86400000", setting.name)
		}
		*setting.target = time.Duration(milliseconds) * time.Millisecond
	}
	if err := overrideCount("SCHEDULER_TRIGGER_BATCH_SIZE", &options.TriggerBatchSize); err != nil {
		return options, err
	}
	if err := overrideCount("SCHEDULER_RECONCILE_BATCH_SIZE", &options.ReconcileBatchSize); err != nil {
		return options, err
	}
	return options, options.Validate()
}

func overrideCount(name string, target *int) error {
	value := os.Getenv(name)
	if value == "" {
		return nil
	}
	count, err := strconv.Atoi(value)
	if err != nil {
		return fmt.Errorf("%s must be an integer", name)
	}
	*target = count
	return nil
}
