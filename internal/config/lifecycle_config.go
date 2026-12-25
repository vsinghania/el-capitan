package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/vsinghania/el-capitan/internal/execution"
)

func loadLifecycleOptions() (execution.LifecycleOptions, error) {
	options := execution.DefaultLifecycleOptions()
	for _, field := range []struct {
		name   string
		target *time.Duration
	}{
		{"EXECUTION_LEASE", &options.Lease.Duration},
		{"EXECUTION_HEARTBEAT_INTERVAL", &options.Lease.Heartbeat},
		{"EXECUTION_RECOVERY_INTERVAL", &options.RecoveryInterval},
		{"EXECUTION_SUSPENSION_EXPIRY_INTERVAL", &options.SuspensionExpiryInterval},
		{"EXECUTION_RETRY_INTERVAL", &options.RetryInterval},
		{"EXECUTION_RECONCILE_INTERVAL", &options.ReconcileInterval},
		{"EXECUTION_RECONCILE_STALE_AGE", &options.ReconcileStaleAge},
	} {
		if value := os.Getenv(field.name); value != "" {
			parsed, err := time.ParseDuration(value)
			if err != nil || parsed%time.Millisecond != 0 || parsed < time.Millisecond || parsed > 24*time.Hour {
				return options, fmt.Errorf("%s must be a whole-millisecond duration between 1ms and 24h", field.name)
			}
			*field.target = parsed
		}
	}
	if value := os.Getenv("EXECUTION_BATCH_SIZE"); value != "" {
		size, err := strconv.Atoi(value)
		if err != nil || size < 1 || size > 1000 {
			return options, errors.New("EXECUTION_BATCH_SIZE must be an integer between 1 and 1000")
		}
		options.BatchSize = size
	}
	return options, options.Validate()
}
