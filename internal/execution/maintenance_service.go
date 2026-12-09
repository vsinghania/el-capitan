package execution

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"
)

type Maintenance struct {
	repository ILifecycleRepository
	options    LifecycleOptions
	observer   ILifecycleObserver
}

func NewMaintenance(repository ILifecycleRepository, options LifecycleOptions, observer ILifecycleObserver) (*Maintenance, error) {
	if repository == nil {
		return nil, errors.New("execution maintenance requires a repository")
	}
	if err := options.Validate(); err != nil {
		return nil, err
	}
	return &Maintenance{repository: repository, options: options, observer: observer}, nil
}

// Run owns the background scans and waits for them to stop on cancellation.
func (maintenance *Maintenance) Run(ctx context.Context) {
	var scans sync.WaitGroup
	scans.Go(func() { maintenance.runScan(ctx, RecoverExpired, maintenance.options.RecoveryInterval) })
	scans.Go(func() { maintenance.runScan(ctx, ActivateRetries, maintenance.options.RetryInterval) })
	scans.Go(func() { maintenance.runScan(ctx, ReconcileDispatches, maintenance.options.ReconcileInterval) })
	scans.Go(func() { maintenance.runScan(ctx, ExpireSuspensions, maintenance.options.RecoveryInterval) })
	scans.Wait()
	slog.InfoContext(ctx, "execution maintenance stopped")
}

func (maintenance *Maintenance) runScan(ctx context.Context, kind SweepKind, interval time.Duration) {
	for ctx.Err() == nil {
		scanCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		result, err := maintenance.repository.Sweep(scanCtx, kind, maintenance.options.BatchSize, maintenance.options.ReconcileStaleAge)
		cancel()
		if maintenance.observer != nil {
			maintenance.observer.ObserveExecutionSweep(kind, result, err != nil && ctx.Err() == nil)
		}
		if err != nil && ctx.Err() == nil {
			slog.WarnContext(ctx, "execution scan failed", "operation", kind, "error", "execution storage failure")
		}
		timer := time.NewTimer(interval)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
		}
	}
}
