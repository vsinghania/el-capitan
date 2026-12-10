//go:build integration

package integrationtest

import (
	"testing"

	"github.com/vsinghania/workflow-engine/internal/platform/jsonschema"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres"
)

func AssertDatabaseInvariants(t *testing.T, database *postgres.Database) {
	t.Helper()
	// Evaluate every relationship from an internally consistent PostgreSQL
	// snapshot even when an engine still processes other obligations.
	type violation struct {
		Invariant string
		ID        string
	}
	var violations []violation
	err := database.ORM().WithContext(t.Context()).Raw(`
		SELECT 'runtime node without owned task' AS invariant, n.id
		FROM workflow_run_nodes n
		LEFT JOIN tasks t ON (t.tenant_id, t.workflow_run_id, t.id) = (n.tenant_id, n.workflow_run_id, n.task_id)
		WHERE t.id IS NULL
		UNION ALL
		SELECT 'workflow task without owned node', t.id
		FROM tasks t
		LEFT JOIN workflow_run_nodes n ON (n.tenant_id, n.workflow_run_id, n.task_id) = (t.tenant_id, t.workflow_run_id, t.id)
		WHERE t.workflow_run_id IS NOT NULL AND n.id IS NULL
		UNION ALL
		SELECT 'edge crosses a tenant or run', e.successor_node_id
		FROM workflow_run_edges e
		LEFT JOIN workflow_run_nodes p ON (p.tenant_id, p.workflow_run_id, p.id) = (e.tenant_id, e.workflow_run_id, e.predecessor_node_id)
		LEFT JOIN workflow_run_nodes s ON (s.tenant_id, s.workflow_run_id, s.id) = (e.tenant_id, e.workflow_run_id, e.successor_node_id)
		WHERE p.id IS NULL OR s.id IS NULL
		UNION ALL
		SELECT 'blocked or skipped task has execution records', t.id
		FROM tasks t
		WHERE t.status IN ('blocked', 'skipped') AND (
		    t.input IS NOT NULL OR t.checkpoint_revision <> 0 OR
		    EXISTS (SELECT 1 FROM attempts a WHERE a.task_id = t.id) OR
		    EXISTS (SELECT 1 FROM outbox o WHERE o.task_id = t.id)
		)
		UNION ALL
		SELECT 'executable task missing owned current dispatch', t.id
		FROM tasks t
		LEFT JOIN outbox o ON (o.tenant_id, o.task_id, o.id, o.definition_version_id) =
		    (t.tenant_id, t.id, t.current_dispatch_id, t.definition_version_id)
		WHERE (t.status IN ('queued', 'running', 'retry_wait', 'suspended', 'succeeded') OR t.attempt_count > 0) AND o.id IS NULL
		UNION ALL
		SELECT 'running attempt count differs from task state', t.id
		FROM tasks t
		WHERE (SELECT count(*) FROM attempts a WHERE a.task_id = t.id AND a.status = 'running') <>
		    CASE WHEN t.status = 'running' THEN 1 ELSE 0 END
		UNION ALL
		SELECT 'waiting suspension disagrees with task state', t.id
		FROM tasks t
		WHERE (SELECT count(*) FROM task_suspensions s WHERE s.task_id = t.id AND s.status = 'waiting') <>
		    CASE WHEN t.status = 'suspended' THEN 1 ELSE 0 END
		    OR (t.status = 'suspended' AND NOT EXISTS (
		        SELECT 1 FROM task_suspensions s
		        WHERE (s.tenant_id, s.task_id, s.id) = (t.tenant_id, t.id, t.active_suspension_id) AND s.status = 'waiting'
		    ))
		UNION ALL
		SELECT 'inconsistent checkpoint revision or owner', t.id
		FROM tasks t
		WHERE (t.checkpoint_revision > 0) <> (t.checkpoint_state IS NOT NULL)
		    OR (t.checkpoint_revision > 0 AND NOT EXISTS (
		        SELECT 1 FROM attempts a
		        WHERE (a.tenant_id, a.task_id, a.id) = (t.tenant_id, t.id, t.checkpoint_attempt_id)
		    ))
		    OR EXISTS (SELECT 1 FROM task_suspensions s WHERE s.task_id = t.id AND s.checkpoint_revision > t.checkpoint_revision)
		UNION ALL
		SELECT 'pending resume has no owned, unacknowledged input', t.id
		FROM tasks t
		WHERE t.pending_resume_suspension_id IS NOT NULL AND NOT EXISTS (
		    SELECT 1 FROM task_suspensions s
		    WHERE (s.tenant_id, s.task_id, s.id) = (t.tenant_id, t.id, t.pending_resume_suspension_id)
		        AND s.status = 'resumed' AND s.resume_input IS NOT NULL AND s.resume_input_acknowledged_at IS NULL
		)
		UNION ALL
		SELECT 'incorrect terminal workflow event count', t.id
		FROM tasks t
		WHERE (SELECT count(*) FROM workflow_events e WHERE e.task_id = t.id) <>
		    CASE WHEN t.workflow_run_id IS NOT NULL AND t.status IN ('succeeded', 'failed', 'skipped') THEN 1 ELSE 0 END
		UNION ALL
		SELECT 'terminal run has nonterminal tasks', r.id
		FROM workflow_runs r
		WHERE r.status IN ('succeeded', 'failed') AND EXISTS (
		    SELECT 1 FROM tasks t WHERE t.workflow_run_id = r.id AND t.status NOT IN ('succeeded', 'failed', 'skipped')
		)
	`).Scan(&violations).Error
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range violations {
		t.Errorf("durable invariant violated for %s: %s", item.ID, item.Invariant)
	}

	type succeededRun struct {
		ID     string
		Schema string
		Result string
	}
	var runs []succeededRun
	err = database.ORM().WithContext(t.Context()).Raw(`
		SELECT id, output_schema::text AS schema, result::text AS result FROM workflow_runs WHERE status = 'succeeded'
	`).Scan(&runs).Error
	if err != nil {
		t.Fatal(err)
	}
	for _, run := range runs {
		if _, err := jsonschema.ValidateValue(t.Context(), []byte(run.Schema), []byte(run.Result)); err != nil {
			t.Errorf("run %s stored a result outside its output schema: %v", run.ID, err)
		}
	}
}
