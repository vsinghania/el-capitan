package workflowrun

import (
	"context"

	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
	"github.com/vsinghania/workflow-engine/internal/tenant"
	"github.com/vsinghania/workflow-engine/internal/workflowdefinition"
)

type IService interface {
	Submit(context.Context, tenant.TenantContext, SubmitRequest) (Summary, bool, error)
	GetRun(context.Context, tenant.TenantContext, string) (Run, error)
	ListRuns(context.Context, tenant.TenantContext, RunQuery) (RunPage, error)
	GetNode(context.Context, tenant.TenantContext, string, string) (Node, error)
	ListNodes(context.Context, tenant.TenantContext, string, NodeQuery) (NodePage, error)
}

type IWorkflowDefinitionReader interface {
	GetVersion(context.Context, tenant.TenantContext, string, int64) (workflowdefinition.Version, error)
	Validate(context.Context, tenant.TenantContext, workflowdefinition.Spec) (workflowdefinition.ValidatedSpec, error)
}

type ITaskDefinitionReader interface {
	GetVersion(context.Context, tenant.TenantContext, taskdefinition.VersionReference) (taskdefinition.Version, error)
}

type IAdmissionRepository interface {
	FindSubmission(context.Context, tenant.TenantContext, string) (Summary, string, bool, error)
	// Admit commits the complete graph and initial task obligations. A duplicate
	// key returns created=false and leaves all existing records untouched.
	Admit(context.Context, tenant.TenantContext, Admission) (Summary, bool, error)
	GetRun(context.Context, tenant.TenantContext, string) (Run, error)
	ListRuns(context.Context, tenant.TenantContext, RunQuery) ([]Summary, error)
	GetNode(context.Context, tenant.TenantContext, string, string) (Node, error)
	ListNodes(context.Context, tenant.TenantContext, string, NodeQuery) ([]Node, error)
}

// InputValidator wraps deterministic schema mismatches with ErrInvalidInput.
type InputValidator func(context.Context, []byte, []byte) error
