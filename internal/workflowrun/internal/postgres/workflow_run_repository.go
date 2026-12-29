package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	platformpostgres "github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/tenant"
	tenantAdmission "github.com/vsinghania/el-capitan/internal/tenant/admission"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
	"gorm.io/gorm"
)

type repository struct {
	database *gorm.DB
}

func NewRepository(database *gorm.DB) workflowrun.IAdmissionRepository {
	return &repository{database: database}
}

func (repository *repository) Admit(ctx context.Context, owner tenant.TenantContext, admission workflowrun.Admission) (workflowrun.Summary, bool, error) {
	run := admission.Run.Summary
	var persisted runRecord
	err := repository.database.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tenantAdmission.RequireActive(tx, owner.TenantID); err != nil {
			return err
		}
		var inserted bool
		var err error
		persisted, inserted, err = insertRunSnapshot(tx, owner.TenantID, admission)
		if err != nil || !inserted {
			return err
		}
		if err := insertGraph(tx, owner.TenantID, admission); err != nil {
			return err
		}
		for _, node := range admission.Nodes {
			if err := insertTask(tx, owner.TenantID, node); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return workflowrun.Summary{}, false, persistenceError("admit workflow run", err)
	}
	if persisted.CreatedAt.IsZero() {
		return workflowrun.Summary{}, false, nil
	}
	run.CreatedAt, run.UpdatedAt = persisted.CreatedAt, persisted.UpdatedAt
	return run, true, nil
}

func insertRunSnapshot(tx *gorm.DB, owner tenant.TenantID, admission workflowrun.Admission) (runRecord, bool, error) {
	run := admission.Run
	var scheduleID string
	var scheduledAt *time.Time
	if origin := run.Schedule; origin != nil {
		scheduleID, scheduledAt = origin.ScheduleID, &origin.ScheduledAt
	}
	var persisted runRecord
	// Submissions conflict on their key and scheduled runs on their occurrence.
	inserted := tx.Raw(`
		INSERT INTO workflow_runs (id, tenant_id, submission_key, submission_fingerprint,
		    definition_version_id, definition_content_hash, input, input_schema, output_schema,
		    output_mapping, status, correlation_id, schedule_id, scheduled_at, created_at, updated_at)
		VALUES (?, ?, NULLIF(?, ''), NULLIF(?, ''), NULLIF(?, ''), ?, CAST(? AS json), CAST(? AS json), CAST(? AS json),
		    CAST(? AS json), ?, ?, NULLIF(?, ''), ?, statement_timestamp(), statement_timestamp())
		ON CONFLICT DO NOTHING
		RETURNING created_at, updated_at
	`, run.ID, owner, admission.Key, admission.Fingerprint,
		run.DefinitionVersionID, run.DefinitionContentHash, string(admission.Run.Input),
		string(admission.Run.InputSchema), string(admission.Run.OutputSchema), string(admission.Run.Output),
		run.Status, run.CorrelationID, scheduleID, scheduledAt).Scan(&persisted)
	return persisted, inserted.RowsAffected != 0, inserted.Error
}

func insertGraph(tx *gorm.DB, owner tenant.TenantID, admission workflowrun.Admission) error {
	nodes := make([]nodeRecord, 0, len(admission.Nodes))
	idsByKey := make(map[string]string, len(admission.Nodes))
	for _, prepared := range admission.Nodes {
		node := prepared.Node
		idsByKey[node.Key] = node.ID
		nodes = append(nodes, nodeRecord{
			ID:            node.ID,
			TenantID:      owner,
			WorkflowRunID: admission.Run.ID,
			NodeKey:       node.Key,
			Kind:          node.Kind,
			TaskID:        node.TaskID,
			InputMapping:  string(node.Input),
		})
	}
	if err := tx.Create(&nodes).Error; err != nil {
		return err
	}

	var edges []edgeRecord
	for _, prepared := range admission.Nodes {
		for _, predecessor := range prepared.Node.DependsOn {
			edges = append(edges, edgeRecord{
				TenantID:          owner,
				WorkflowRunID:     admission.Run.ID,
				PredecessorNodeID: idsByKey[predecessor],
				SuccessorNodeID:   prepared.Node.ID,
			})
		}
	}
	if len(edges) == 0 {
		return nil
	}
	return tx.Create(&edges).Error
}

func insertTask(tx *gorm.DB, owner tenant.TenantID, node workflowrun.NodeAdmission) error {
	item := node.Task
	// Empty bytes denote SQL NULL. A mapped JSON null uses the four-byte
	// JSON document and remains distinguishable from unresolved input.
	err := tx.Exec(`
		INSERT INTO tasks (id, tenant_id, workflow_run_id, definition_owner_id, definition_version_id,
		    correlation_id, input, status, max_attempts, max_suspensions, attempt_timeout_ms, task_timeout_ms, retry_base_ms,
		    retry_cap_ms, current_dispatch_id, error_code, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, CAST(NULLIF(?, '') AS json), ?, ?, ?, ?, ?, ?, ?, NULLIF(?, ''), NULLIF(?, ''),
		    statement_timestamp(), statement_timestamp())
	`, item.ID, owner, item.WorkflowRunID, node.DefinitionOwner, item.DefinitionVersionID,
		item.CorrelationID, string(item.Input), item.Status, item.Policy.MaxAttempts, item.Policy.MaxSuspensions,
		item.Policy.AttemptTimeout.Milliseconds(), item.Policy.TaskTimeoutMilliseconds(), item.Policy.RetryBase.Milliseconds(), item.Policy.RetryCap.Milliseconds(),
		node.DispatchID, item.ErrorCode).Error
	if err != nil || node.DispatchID == "" {
		return err
	}
	return tx.Exec(`
		INSERT INTO outbox (id, tenant_id, task_id, definition_version_id, created_at)
		VALUES (?, ?, ?, ?, statement_timestamp())
	`, node.DispatchID, owner, item.ID, item.DefinitionVersionID).Error
}

const summaryColumns = `
	r.id, r.definition_version_id, r.definition_content_hash, d.name AS definition_name,
	v.version AS definition_version, r.status, r.correlation_id, r.error_code, r.created_at, r.updated_at, r.finished_at,
	r.schedule_id, r.scheduled_at
`

func (repository *repository) tenantRunsQuery(ctx context.Context, owner tenant.TenantContext) *gorm.DB {
	return repository.database.WithContext(ctx).Table("workflow_runs r").
		Joins("LEFT JOIN workflow_definition_versions v ON (v.tenant_id, v.id) = (r.tenant_id, r.definition_version_id)").
		Joins("LEFT JOIN workflow_definitions d ON (d.tenant_id, d.id) = (v.tenant_id, v.workflow_definition_id)").
		Where("r.tenant_id = ?", owner.TenantID)
}

func (repository *repository) FindSubmission(ctx context.Context, owner tenant.TenantContext, key string) (workflowrun.Summary, string, bool, error) {
	var row runRecord
	err := repository.tenantRunsQuery(ctx, owner).Select(summaryColumns+", r.submission_fingerprint").
		Where("r.submission_key = ?", key).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return workflowrun.Summary{}, "", false, nil
	}
	if err != nil {
		return workflowrun.Summary{}, "", false, persistenceError("find workflow submission", err)
	}
	return row.summary(), row.SubmissionFingerprint, true, nil
}

func (repository *repository) GetRun(ctx context.Context, owner tenant.TenantContext, runID string) (workflowrun.Run, error) {
	var row runRecord
	err := repository.tenantRunsQuery(ctx, owner).Select(summaryColumns+", r.input, r.input_schema, r.output_schema, r.output_mapping, r.result").
		Where("r.id = ?", runID).Take(&row).Error
	if err != nil {
		return workflowrun.Run{}, persistenceError("get workflow run", err)
	}
	return row.run(), nil
}

func (repository *repository) ListRuns(ctx context.Context, owner tenant.TenantContext, query workflowrun.RunQuery) ([]workflowrun.Summary, error) {
	selected := repository.tenantRunsQuery(ctx, owner).Select(summaryColumns).Where("r.id > ?", query.AfterID)
	if query.ScheduleID != "" {
		selected = selected.Where("r.schedule_id = ?", query.ScheduleID)
	}
	var rows []runRecord
	if err := selected.Order("r.id").Limit(query.Limit).Find(&rows).Error; err != nil {
		return nil, persistenceError("list workflow runs", err)
	}
	items := make([]workflowrun.Summary, 0, len(rows))
	for _, row := range rows {
		items = append(items, row.summary())
	}
	return items, nil
}

const nodeColumns = `
	n.id, n.node_key, n.kind, n.task_id, t.status,
	COALESCE((
	    SELECT json_agg(p.node_key ORDER BY p.node_key)
	    FROM workflow_run_edges e
	    JOIN workflow_run_nodes p
	        ON (p.tenant_id, p.workflow_run_id, p.id) = (e.tenant_id, e.workflow_run_id, e.predecessor_node_id)
	    WHERE (e.tenant_id, e.workflow_run_id, e.successor_node_id) = (n.tenant_id, n.workflow_run_id, n.id)
	), '[]'::json) AS dependencies
`

func (repository *repository) runNodesQuery(ctx context.Context, owner tenant.TenantContext, runID string) *gorm.DB {
	return repository.database.WithContext(ctx).Table("workflow_run_nodes n").
		Joins("JOIN tasks t ON (t.tenant_id, t.workflow_run_id, t.id) = (n.tenant_id, n.workflow_run_id, n.task_id)").
		Where("n.tenant_id = ? AND n.workflow_run_id = ?", owner.TenantID, runID)
}

func (repository *repository) GetNode(ctx context.Context, owner tenant.TenantContext, runID, key string) (workflowrun.Node, error) {
	var row nodeView
	err := repository.runNodesQuery(ctx, owner, runID).Select(nodeColumns+", n.input_mapping").
		Where("n.node_key = ?", key).Take(&row).Error
	if err != nil {
		return workflowrun.Node{}, persistenceError("get workflow node", err)
	}
	return row.node()
}

func (repository *repository) ListNodes(ctx context.Context, owner tenant.TenantContext, runID string, query workflowrun.NodeQuery) ([]workflowrun.Node, error) {
	var run struct{ ID string }
	if err := repository.tenantRunsQuery(ctx, owner).Select("r.id").Where("r.id = ?", runID).Take(&run).Error; err != nil {
		return nil, persistenceError("find workflow run for nodes", err)
	}
	var rows []nodeView
	err := repository.runNodesQuery(ctx, owner, runID).Select(nodeColumns).Where("n.node_key > ?", query.AfterKey).
		Order("n.node_key").Limit(query.Limit).Find(&rows).Error
	if err != nil {
		return nil, persistenceError("list workflow nodes", err)
	}
	items := make([]workflowrun.Node, 0, len(rows))
	for _, row := range rows {
		node, err := row.node()
		if err != nil {
			return nil, err
		}
		items = append(items, node)
	}
	return items, nil
}

func persistenceError(operation string, err error) error {
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return workflowrun.ErrNotFound
	}
	if platformpostgres.IsUnavailable(err) {
		return fmt.Errorf("%s: %w: %w", operation, workflowrun.ErrUnavailable, err)
	}
	return fmt.Errorf("%s: %w", operation, err)
}
