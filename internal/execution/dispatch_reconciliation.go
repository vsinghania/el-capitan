package execution

import "context"

func runDispatchReconciliation(ctx context.Context, service *LifecycleService) {
	service.runScan(ctx, ReconcileDispatches, service.options.ReconcileInterval, func(scanCtx context.Context) (SweepResult, error) {
		return service.repository.ReconcileDispatches(scanCtx, service.options.BatchSize, service.options.ReconcileStaleAge)
	})
}
