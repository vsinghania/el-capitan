package postgres

import (
	"context"

	"github.com/vsinghania/workflow-engine/internal/orchestration"
	"github.com/vsinghania/workflow-engine/internal/task"
	"gorm.io/gorm"
)

type eventTransaction struct {
	database *gorm.DB
	key      orchestration.EventKey
}

func (tx *eventTransaction) Graph(ctx context.Context) ([]orchestration.Node, []orchestration.Edge, error) {
	database := tx.database.WithContext(ctx)
	var nodes []orchestration.Node
	if err := database.Raw(`
		SELECT n.id, n.task_id, t.status
		FROM workflow_run_nodes n
		JOIN tasks t ON (t.tenant_id, t.workflow_run_id, t.id) = (n.tenant_id, n.workflow_run_id, n.task_id)
		WHERE n.tenant_id = ? AND n.workflow_run_id = ?
	`, tx.key.TenantID, tx.key.RunID).Scan(&nodes).Error; err != nil {
		return nil, nil, err
	}
	var edges []orchestration.Edge
	err := database.Raw(`
		SELECT predecessor_node_id AS predecessor_id, successor_node_id AS successor_id
		FROM workflow_run_edges
		WHERE tenant_id = ? AND workflow_run_id = ?
	`, tx.key.TenantID, tx.key.RunID).Scan(&edges).Error
	return nodes, edges, err
}

func (tx *eventTransaction) TaskInput(ctx context.Context, taskID string) (orchestration.TaskInput, error) {
	var input orchestration.TaskInput
	err := expectOne(tx.database.WithContext(ctx).Raw(`
		SELECT n.input_mapping AS mapping, v.input_schema AS schema
		FROM workflow_run_nodes n
		JOIN tasks t ON (t.tenant_id, t.workflow_run_id, t.id) = (n.tenant_id, n.workflow_run_id, n.task_id)
		JOIN task_definition_versions v ON (v.tenant_id, v.id) = (t.definition_owner_id, t.definition_version_id)
		WHERE t.tenant_id = ? AND t.workflow_run_id = ? AND t.id = ? AND t.status = 'blocked'
	`, tx.key.TenantID, tx.key.RunID, taskID).Scan(&input), "read blocked task input contract")
	return input, err
}

func (tx *eventTransaction) NodeOutput(ctx context.Context, nodeKey string) ([]byte, error) {
	var output struct{ Result []byte }
	err := expectOne(tx.database.WithContext(ctx).Raw(`
		SELECT t.result
		FROM workflow_run_nodes n
		JOIN tasks t ON (t.tenant_id, t.workflow_run_id, t.id) = (n.tenant_id, n.workflow_run_id, n.task_id)
		WHERE n.tenant_id = ? AND n.workflow_run_id = ? AND n.node_key = ? AND t.status = 'succeeded'
	`, tx.key.TenantID, tx.key.RunID, nodeKey).Scan(&output), "read succeeded node output")
	return output.Result, err
}

func (tx *eventTransaction) TransitionTasks(ctx context.Context, transitions []orchestration.TaskTransition) error {
	database := tx.database.WithContext(ctx)
	for _, transition := range transitions {
		if err := tx.transitionTask(database, transition); err != nil {
			return err
		}
	}
	// All affected task locks precede dispatch writes. The deferred
	// current-dispatch FK enforces ownership when the transaction commits.
	for _, transition := range transitions {
		if transition.Status != task.Queued {
			continue
		}
		inserted := database.Exec(`
			INSERT INTO outbox (id, tenant_id, task_id, definition_version_id, created_at)
			SELECT current_dispatch_id, tenant_id, id, definition_version_id, statement_timestamp()
			FROM tasks
			WHERE tenant_id = ? AND workflow_run_id = ? AND id = ?
		`, tx.key.TenantID, tx.key.RunID, transition.TaskID)
		if err := expectOne(inserted, "insert dependent dispatch"); err != nil {
			return err
		}
	}
	return nil
}

func (tx *eventTransaction) transitionTask(database *gorm.DB, transition orchestration.TaskTransition) error {
	if transition.Status != task.Queued {
		return expectOne(database.Exec(`
			UPDATE tasks
			SET status = ?, error_code = ?, updated_at = statement_timestamp()
			WHERE tenant_id = ? AND workflow_run_id = ? AND id = ? AND status = 'blocked'
		`, transition.Status, transition.ErrorCode, tx.key.TenantID, tx.key.RunID, transition.TaskID), "finish blocked task")
	}
	return expectOne(database.Exec(`
		UPDATE tasks
		SET status = 'queued', input = CAST(? AS json), current_dispatch_id = ?, updated_at = statement_timestamp()
		WHERE tenant_id = ? AND workflow_run_id = ? AND id = ? AND status = 'blocked'
	`, string(transition.Input), transition.DispatchID, tx.key.TenantID, tx.key.RunID, transition.TaskID), "activate blocked task")
}

func (tx *eventTransaction) Finalize(ctx context.Context, outcome orchestration.Outcome) error {
	return expectOne(tx.database.WithContext(ctx).Exec(`
		UPDATE workflow_runs
		SET status = ?, result = CAST(NULLIF(?, '') AS json), error_code = NULLIF(?, ''),
		    finished_at = statement_timestamp(), updated_at = statement_timestamp()
		WHERE tenant_id = ? AND id = ? AND status = 'running'
	`, outcome.Status, string(outcome.Result), outcome.ErrorCode, tx.key.TenantID, tx.key.RunID), "finalize workflow run")
}
