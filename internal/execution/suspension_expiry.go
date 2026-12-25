package execution

import "context"

func runSuspensionExpiry(ctx context.Context, service *LifecycleService) {
	service.runScan(ctx, ExpireSuspensions, service.options.SuspensionExpiryInterval, func(scanCtx context.Context) (SweepResult, error) {
		return service.repository.ExpireSuspensions(scanCtx, service.options.BatchSize)
	})
}
