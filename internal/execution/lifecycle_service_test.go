package execution

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestLifecycleServiceStartsAndJoinsAllLoops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		started := make(chan SweepKind, 4)
		cancelled := make(chan SweepKind, 4)
		release := make(chan struct{})
		defer close(release)
		repository := lifecycleTestRepository{scan: func(ctx context.Context, kind SweepKind, _ int, _ time.Duration) (SweepResult, error) {
			started <- kind
			<-ctx.Done()
			cancelled <- kind
			<-release
			return SweepResult{}, ctx.Err()
		}}
		service, err := NewLifecycleService(repository, DefaultLifecycleOptions(), nil)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			service.Run(ctx)
		}()

		// Every scan must start while the others are still blocked.
		synctest.Wait()
		requireLifecycleScans(t, started)
		cancel()
		synctest.Wait()
		requireLifecycleScans(t, cancelled)
		for range 4 {
			select {
			case <-done:
				t.Fatal("Run returned before all scans exited")
			default:
			}
			release <- struct{}{}
			synctest.Wait()
		}
		<-done
	})
}

func requireLifecycleScans(t *testing.T, scans <-chan SweepKind) {
	t.Helper()
	if len(scans) != 4 {
		t.Fatalf("received %d scans, want 4", len(scans))
	}
	seen := make(map[SweepKind]bool)
	for range 4 {
		seen[<-scans] = true
	}
	for _, kind := range []SweepKind{RecoverExpired, ActivateRetries, ReconcileDispatches, ExpireSuspensions} {
		if !seen[kind] {
			t.Errorf("missing %s scan", kind)
		}
	}
}

func TestLifecycleLoops(t *testing.T) {
	options := DefaultLifecycleOptions()
	options.BatchSize = 17
	options.RecoveryInterval = 2 * time.Second
	options.RetryInterval = 3 * time.Second
	options.ReconcileInterval = 4 * time.Second
	options.ReconcileStaleAge = 9 * time.Second
	options.SuspensionExpiryInterval = 7 * time.Second

	for _, loop := range []struct {
		kind     SweepKind
		run      func(context.Context, *LifecycleService)
		interval time.Duration
		staleAge time.Duration
	}{
		{RecoverExpired, runRecovery, options.RecoveryInterval, 0},
		{ActivateRetries, runRetryActivation, options.RetryInterval, 0},
		{ReconcileDispatches, runDispatchReconciliation, options.ReconcileInterval, options.ReconcileStaleAge},
		{ExpireSuspensions, runSuspensionExpiry, options.SuspensionExpiryInterval, 0},
	} {
		t.Run(string(loop.kind), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				started := time.Now()
				scans := 0
				observations := 0
				repository := lifecycleTestRepository{scan: func(scanCtx context.Context, kind SweepKind, limit int, staleAge time.Duration) (SweepResult, error) {
					if kind != loop.kind || limit != options.BatchSize || staleAge != loop.staleAge {
						t.Errorf("unexpected scan %s, limit %d, stale age %v", kind, limit, staleAge)
					}
					if deadline, ok := scanCtx.Deadline(); !ok || deadline.Sub(time.Now()) != 5*time.Second {
						t.Errorf("unexpected scan deadline %v", deadline)
					}
					scans++
					if scans == 1 {
						if time.Now() != started {
							t.Error("first scan was delayed")
						}
						time.Sleep(time.Second)
						return SweepResult{Transitions: []Transition{{Status: "failed", Reason: TaskTimeout}}}, errors.New("partial failure")
					}
					if time.Since(started) != time.Second+loop.interval {
						t.Errorf("second scan started after %v", time.Since(started))
					}
					<-scanCtx.Done()
					return SweepResult{}, scanCtx.Err()
				}}
				observer := lifecycleTestObserver{observe: func(kind SweepKind, result SweepResult, failed bool) {
					observations++
					if kind != loop.kind || failed != (observations == 1) {
						t.Errorf("observation %d: %s, failed=%t", observations, kind, failed)
					}
					if observations == 1 && (len(result.Transitions) != 1 || result.Transitions[0].Reason != TaskTimeout) {
						t.Errorf("lost committed transition: %+v", result)
					}
				}}
				service, err := NewLifecycleService(repository, options, observer)
				if err != nil {
					t.Fatal(err)
				}
				done := make(chan struct{})
				go func() {
					defer close(done)
					loop.run(ctx, service)
				}()
				time.Sleep(time.Second + loop.interval)
				synctest.Wait()
				cancel()
				<-done
				if scans != 2 || observations != 2 {
					t.Fatalf("scans=%d observations=%d", scans, observations)
				}
			})
		})
		t.Run(string(loop.kind)+"_cancel_between_scans", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				repository := lifecycleTestRepository{scan: func(context.Context, SweepKind, int, time.Duration) (SweepResult, error) {
					return SweepResult{}, nil
				}}
				service, err := NewLifecycleService(repository, options, nil)
				if err != nil {
					t.Fatal(err)
				}
				done := make(chan struct{})
				go func() {
					defer close(done)
					loop.run(ctx, service)
				}()
				synctest.Wait()
				cancelled := time.Now()
				cancel()
				<-done
				if time.Now() != cancelled {
					t.Fatal("loop waited for the next scan after cancellation")
				}
			})
		})
	}
}

type lifecycleTestRepository struct {
	scan func(context.Context, SweepKind, int, time.Duration) (SweepResult, error)
}

func (repository lifecycleTestRepository) RecoverExpired(ctx context.Context, limit int) (SweepResult, error) {
	return repository.scan(ctx, RecoverExpired, limit, 0)
}

func (repository lifecycleTestRepository) ActivateRetries(ctx context.Context, limit int) (SweepResult, error) {
	return repository.scan(ctx, ActivateRetries, limit, 0)
}

func (repository lifecycleTestRepository) ReconcileDispatches(ctx context.Context, limit int, staleAge time.Duration) (SweepResult, error) {
	return repository.scan(ctx, ReconcileDispatches, limit, staleAge)
}

func (repository lifecycleTestRepository) ExpireSuspensions(ctx context.Context, limit int) (SweepResult, error) {
	return repository.scan(ctx, ExpireSuspensions, limit, 0)
}

type lifecycleTestObserver struct {
	observe func(SweepKind, SweepResult, bool)
}

func (observer lifecycleTestObserver) ObserveExecution(string) {}

func (observer lifecycleTestObserver) ObserveExecutionSweep(kind SweepKind, result SweepResult, failed bool) {
	observer.observe(kind, result, failed)
}
