// Package task owns standalone task admission and inspection.
package task

import (
	"context"

	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
	"github.com/vsinghania/workflow-engine/internal/tenant"
)

type IService interface {
	Submit(context.Context, tenant.TenantContext, SubmitRequest) (Task, bool, error)
	GetTask(context.Context, tenant.TenantContext, string) (Task, error)
	ListTasks(context.Context, tenant.TenantContext, Query) (Page, error)
}

type IDefinitionResolver interface {
	GetVersion(context.Context, tenant.TenantContext, taskdefinition.VersionReference) (taskdefinition.Version, error)
}

type ITaskRepository interface {
	FindSubmission(context.Context, tenant.TenantContext, string) (Task, string, bool, error)
	// Create commits the task and its first dispatch together. A duplicate
	// submission key returns created=false without inserting either record.
	Create(ctx context.Context, scope tenant.TenantContext, submission Submission) (created bool, err error)
	GetTask(context.Context, tenant.TenantContext, string) (Task, error)
	ListTasks(context.Context, tenant.TenantContext, Query) ([]Task, error)
}

type ISubmissionObserver interface {
	Accepted(context.Context, Task, bool)
}

type InputValidator func(ctx context.Context, schema, input []byte) error
