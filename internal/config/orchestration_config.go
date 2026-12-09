package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/vsinghania/workflow-engine/internal/orchestration"
)

func loadOrchestrationOptions() (orchestration.Options, error) {
	options := orchestration.DefaultOptions()
	for _, setting := range []struct {
		name   string
		target *time.Duration
	}{
		{"ORCHESTRATION_POLL_INTERVAL_MS", &options.PollInterval},
		{"ORCHESTRATION_RETRY_BASE_MS", &options.RetryBase},
		{"ORCHESTRATION_RETRY_CAP_MS", &options.RetryCap},
		{"ORCHESTRATION_DISCOVERY_TIMEOUT_MS", &options.DiscoveryTimeout},
		{"ORCHESTRATION_EVENT_TIMEOUT_MS", &options.EventTimeout},
		{"ORCHESTRATION_RETRY_WRITE_TIMEOUT_MS", &options.RetryWriteTimeout},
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
	if value := os.Getenv("ORCHESTRATION_BATCH_SIZE"); value != "" {
		size, err := strconv.Atoi(value)
		if err != nil || size < 1 || size > 1000 {
			return options, errors.New("ORCHESTRATION_BATCH_SIZE must be an integer between 1 and 1000")
		}
		options.BatchSize = size
	}
	return options, options.Validate()
}
