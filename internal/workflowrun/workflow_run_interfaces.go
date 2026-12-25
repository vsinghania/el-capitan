package workflowrun

import (
	"context"

	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workflowdefinition"
)

type IService interface {
	Submit(context.Context, tenant.TenantContext, SubmitRequest) (Summary, bool, error)
	// Prepare resolves and validates a registered run without persisting it.
	// The caller supplies an origin and commits it through IAdmissionWriter.
	Prepare(context.Context, tenant.TenantContext, PrepareRequest) (Admission, error)
	GetRun(context.Context, tenant.TenantContext, string) (Run, error)
	ListRuns(context.Context, tenant.TenantContext, RunQuery) (RunPage, error)
	GetNode(context.Context, tenant.TenantContext, string, string) (Node, error)
	ListNodes(context.Context, tenant.TenantContext, string, NodeQuery) (NodePage, error)
}

type IWorkflowDefinitionReader interface {
	GetVersion(context.Context, tenant.TenantContext, string, int64) (workflowdefinition.Version, error)
	GetLatestVersion(context.Context, tenant.TenantContext, string) (workflowdefinition.Version, error)
	Validate(context.Context, tenant.TenantContext, workflowdefinition.Spec) (workflowdefinition.ValidatedSpec, error)
}

type ITaskDefinitionReader interface {
	GetVersion(context.Context, tenant.TenantContext, taskdefinition.VersionReference) (taskdefinition.Version, error)
}

// IAdmissionWriter persists the complete graph and initial task obligations
// atomically, within the enclosing transaction if its implementation has one.
// A duplicate submission key or schedule occurrence returns created=false and
// leaves all existing records untouched.
type IAdmissionWriter interface {
	Admit(context.Context, tenant.TenantContext, Admission) (Summary, bool, error)
}

type IAdmissionRepository interface {
	IAdmissionWriter
	FindSubmission(context.Context, tenant.TenantContext, string) (Summary, string, bool, error)
	GetRun(context.Context, tenant.TenantContext, string) (Run, error)
	ListRuns(context.Context, tenant.TenantContext, RunQuery) ([]Summary, error)
	GetNode(context.Context, tenant.TenantContext, string, string) (Node, error)
	ListNodes(context.Context, tenant.TenantContext, string, NodeQuery) ([]Node, error)
}

// InputValidator wraps deterministic schema mismatches with ErrInvalidInput.
type InputValidator func(context.Context, []byte, []byte) error
