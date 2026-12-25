// Package factory assembles schedule management and the scheduler.
package factory

import (
	"github.com/vsinghania/el-capitan/internal/platform/cronexpr"
	"github.com/vsinghania/el-capitan/internal/platform/identity"
	platformpostgres "github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/schedule"
	"github.com/vsinghania/el-capitan/internal/schedule/internal/postgres"
	workflowRunServiceFactory "github.com/vsinghania/el-capitan/internal/workflowrun/factory"
)

func NewPostgresService(database *platformpostgres.Database, runs schedule.IRunPreparer, options schedule.ServiceOptions) (schedule.IService, error) {
	return schedule.NewService(schedule.Dependencies{
		Repository: postgres.NewRepository(database.ORM()),
		Runs:       runs,
		ParseCron:  parseCron,
		NewID:      identity.NewID,
	}, options)
}

func NewPostgresScheduler(database *platformpostgres.Database, runs schedule.IRunPreparer, observer schedule.IObserver, options schedule.SchedulerOptions) (*schedule.Scheduler, error) {
	return schedule.NewScheduler(schedule.SchedulerDependencies{
		Repository: postgres.NewSchedulerRepository(database.ORM(), workflowRunServiceFactory.NewTransactionalWriter),
		Runs:       runs,
		ParseCron:  parseCron,
		Observer:   observer,
	}, options)
}

func parseCron(expression, timezone string) (schedule.ICronExpression, error) {
	return cronexpr.Parse(expression, timezone)
}
