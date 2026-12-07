package execution

import (
	"testing"
	"time"
)

func TestRetryDelayCapsExponentialGrowthAndSamplesFullWindow(t *testing.T) {
	for _, test := range []struct {
		attempt int
		want    time.Duration
	}{
		{1, time.Second},
		{2, 2 * time.Second},
		{5, 16 * time.Second},
		{6, 30 * time.Second},
		{100, 30 * time.Second},
	} {
		upperBound := func(exclusive int64) int64 { return exclusive - 1 }
		if delay := RetryDelay(1000, 30000, test.attempt, upperBound); delay != test.want {
			t.Errorf("attempt %d upper bound = %v, want %v", test.attempt, delay, test.want)
		}
		lowerBound := func(int64) int64 { return 0 }
		if delay := RetryDelay(1000, 30000, test.attempt, lowerBound); delay != 0 {
			t.Errorf("attempt %d lower bound = %v, want 0", test.attempt, delay)
		}
	}
}

func TestLeasePolicyRequiresHeartbeatMargin(t *testing.T) {
	options := DefaultLifecycleOptions()
	if err := options.Validate(); err != nil {
		t.Fatal(err)
	}
	options.Lease.Heartbeat++
	if err := options.Validate(); err == nil {
		t.Fatal("heartbeat within less than the required lease margin accepted")
	}
}
