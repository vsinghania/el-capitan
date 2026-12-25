package execution

import (
	"errors"
	"fmt"
	"time"

	"github.com/vsinghania/el-capitan/internal/platform/backoff"
)

// LeasePolicy applies to new claims and heartbeats. Previously granted leases
// remain valid through their recorded expiry.
type LeasePolicy struct {
	Duration  time.Duration
	Heartbeat time.Duration
}

func (policy LeasePolicy) Validate() error {
	if policy.Duration < 3*time.Millisecond || policy.Duration > time.Hour ||
		policy.Heartbeat < time.Millisecond || policy.Heartbeat > policy.Duration/3 ||
		policy.Duration%time.Millisecond != 0 || policy.Heartbeat%time.Millisecond != 0 {
		return errors.New("execution lease must be 3ms to 1h, with heartbeat between 1ms and one third of the lease")
	}
	return nil
}

type LifecycleOptions struct {
	Lease                    LeasePolicy
	RecoveryInterval         time.Duration
	SuspensionExpiryInterval time.Duration
	RetryInterval            time.Duration
	ReconcileInterval        time.Duration
	ReconcileStaleAge        time.Duration
	BatchSize                int
}

func DefaultLifecycleOptions() LifecycleOptions {
	return LifecycleOptions{
		Lease:                    LeasePolicy{Duration: 30 * time.Second, Heartbeat: 10 * time.Second},
		RecoveryInterval:         time.Second,
		SuspensionExpiryInterval: time.Second,
		RetryInterval:            time.Second,
		ReconcileInterval:        5 * time.Second,
		ReconcileStaleAge:        5 * time.Minute,
		BatchSize:                100,
	}
}

func (options LifecycleOptions) Validate() error {
	if err := options.Lease.Validate(); err != nil {
		return err
	}
	for _, field := range []struct {
		name     string
		duration time.Duration
	}{
		{"recovery interval", options.RecoveryInterval},
		{"suspension expiry interval", options.SuspensionExpiryInterval},
		{"retry interval", options.RetryInterval},
		{"reconciliation interval", options.ReconcileInterval},
		{"reconciliation stale age", options.ReconcileStaleAge},
	} {
		if field.duration < time.Millisecond || field.duration > 24*time.Hour {
			return fmt.Errorf("%s must be between 1ms and 24h", field.name)
		}
	}
	if options.ReconcileStaleAge < options.ReconcileInterval {
		return errors.New("reconciliation stale age must be at least the reconciliation interval")
	}
	if options.BatchSize < 1 || options.BatchSize > 1000 {
		return errors.New("lifecycle batch size must be between 1 and 1000")
	}
	return nil
}

// RetryDelay applies the shared backoff to an execution failure.
func RetryDelay(baseMS, capMS int64, failureCount int, sample func(upperExclusive int64) int64) time.Duration {
	return backoff.Delay(baseMS, capMS, failureCount, sample)
}

// SweepKind identifies a lifecycle scan in logs and metrics.
type SweepKind string

const (
	RecoverExpired      SweepKind = "recover_expired"
	ActivateRetries     SweepKind = "activate_retries"
	ReconcileDispatches SweepKind = "reconcile_dispatches"
	ExpireSuspensions   SweepKind = "expire_suspensions"
)

type Transition struct {
	Status        string
	Reason        string
	AttemptReason string
}

type SweepResult struct {
	Transitions         []Transition
	Lag                 time.Duration
	QueuedAge           time.Duration
	PendingPublications int
}
