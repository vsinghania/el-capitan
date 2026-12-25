package execution

import "context"

func runRecovery(ctx context.Context, service *LifecycleService) {
	service.runScan(ctx, RecoverExpired, service.options.RecoveryInterval, func(scanCtx context.Context) (SweepResult, error) {
		return service.repository.RecoverExpired(scanCtx, service.options.BatchSize)
	})
}
