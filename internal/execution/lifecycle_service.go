package execution

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"
)

// LifecycleService runs independent scans under the caller's context.
type LifecycleService struct {
	repository ILifecycleRepository
	options    LifecycleOptions
	observer   ILifecycleObserver
}

func NewLifecycleService(repository ILifecycleRepository, options LifecycleOptions, observer ILifecycleObserver) (*LifecycleService, error) {
	if repository == nil {
		return nil, errors.New("execution lifecycle requires a repository")
	}
	if err := options.Validate(); err != nil {
		return nil, err
	}
	return &LifecycleService{repository: repository, options: options, observer: observer}, nil
}

// Run starts all four loops under ctx and waits for them to exit on cancellation.
func (service *LifecycleService) Run(ctx context.Context) {
	var loops sync.WaitGroup
	loops.Go(func() { runRecovery(ctx, service) })
	loops.Go(func() { runRetryActivation(ctx, service) })
	loops.Go(func() { runDispatchReconciliation(ctx, service) })
	loops.Go(func() { runSuspensionExpiry(ctx, service) })
	loops.Wait()
}

func (service *LifecycleService) runScan(
	ctx context.Context,
	kind SweepKind,
	interval time.Duration,
	scan func(context.Context) (SweepResult, error),
) {
	for ctx.Err() == nil {
		scanCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		result, err := scan(scanCtx)
		cancel()
		failed := err != nil && ctx.Err() == nil
		if service.observer != nil {
			service.observer.ObserveExecutionSweep(kind, result, failed)
		}
		if failed {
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
