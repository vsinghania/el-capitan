package execution

import "context"

func runRetryActivation(ctx context.Context, service *LifecycleService) {
	service.runScan(ctx, ActivateRetries, service.options.RetryInterval, func(scanCtx context.Context) (SweepResult, error) {
		return service.repository.ActivateRetries(scanCtx, service.options.BatchSize)
	})
}
