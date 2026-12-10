//go:build integration && reliability

package integration

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/vsinghania/workflow-engine/internal/integrationtest"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres"
	"github.com/vsinghania/workflow-engine/internal/platform/rabbitmq"
	"github.com/vsinghania/workflow-engine/internal/workerwire"
	workflow "github.com/vsinghania/workflow-engine/worker-sdk/go"
)

type reliabilityWorkload struct {
	name               string
	submissions, nodes int
	replicas, workers  int
}

func TestWorkflowPerformanceBaseline(t *testing.T) {
	if os.Getenv("WORKFLOW_TEST_PERFORMANCE") != "1" {
		t.Skip("run make benchmark-workflow")
	}
	binary := buildReliabilityEngine(t)
	for _, workload := range []reliabilityWorkload{
		{name: "standalone", submissions: 1000, replicas: 1, workers: 1},
		{name: "small-single", submissions: 100, nodes: 7, replicas: 1, workers: 1},
		{name: "small-replicated", submissions: 100, nodes: 7, replicas: 2, workers: 1},
		{name: "medium", submissions: 20, nodes: 30, replicas: 1, workers: 2},
		{name: "maximum-nodes", submissions: 1, nodes: 100, replicas: 1, workers: 2},
	} {
		t.Run(workload.name, func(t *testing.T) {
			runReliabilityWorkload(t, binary, workload)
		})
	}
}

func runReliabilityWorkload(t *testing.T, binary string, workload reliabilityWorkload) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 70*time.Second)
	defer cancel()
	fixture := newReliabilityFixture(t, os.Getenv("TEST_BROKER_URL"))
	databaseURL, err := url.Parse(fixture.options.URL)
	if err != nil {
		t.Fatal("invalid test database URL")
	}
	query := databaseURL.Query()
	query.Set("application_name", "workflow-reliability-benchmark")
	databaseURL.RawQuery = query.Encode()

	clients := make([]*workflow.Client, 0, workload.replicas)
	engines := make([]*reliabilityEngineProcess, 0, workload.replicas)
	enginePIDs := make([]string, 0, workload.replicas)
	var firstEndpoint string
	for index := range workload.replicas {
		engine := startReliabilityEngine(t, ctx, binary, databaseURL.String(), fixture.brokerURL,
			"ORCHESTRATION_POLL_INTERVAL_MS=250", "ORCHESTRATION_BATCH_SIZE=100",
			"DATABASE_MAX_OPEN_CONNS=16", "DATABASE_MAX_IDLE_CONNS=4",
			"EXECUTION_RECONCILE_INTERVAL=5s", "EXECUTION_RECONCILE_STALE_AGE=5m")
		if index == 0 {
			firstEndpoint = engine.endpoint
		}
		clients = append(clients, integrationtest.Client(t, engine.endpoint, fixture.actor.Key))
		engines = append(engines, engine)
		enginePIDs = append(enginePIDs, strconv.Itoa(engine.command.Process.Pid))
	}

	var workers []*integrationtest.WorkerProcess
	var workerPIDs []string
	for index := range workload.workers {
		worker := integrationtest.LaunchWorkerProcess(t, ctx, integrationtest.WorkerProcessOptions{
			Endpoint: firstEndpoint, TaskName: fixture.taskName, APIKey: fixture.actor.Key, BrokerURL: fixture.brokerURL,
			WorkerID: fmt.Sprintf("benchmark-worker-%d", index), Mode: "measure",
		})
		workers = append(workers, worker)
		workerPIDs = append(workerPIDs, strconv.Itoa(worker.PID()))
	}
	connection, err := rabbitmq.Open(ctx, fixture.brokerURL)
	if err != nil {
		t.Fatal("connect queue sampler")
	}
	defer connection.Close()
	channel, err := rabbitmq.OpenChannel(ctx, connection)
	if err != nil {
		t.Fatal("open queue sampler")
	}
	queueName := workerwire.ReadyQueue(string(fixture.actor.Scope.TenantID), fixture.versionID)
	integrationtest.AwaitConsumers(t, ctx, fixture.brokerURL, queueName, workload.workers)

	definition := workload.definition(fixture.taskName)
	for index := range 5 {
		if err := admitReliabilityWorkload(ctx, clients[0], fixture.taskName, definition, fmt.Sprintf("warm-%d", index)); err != nil {
			t.Fatal(err)
		}
	}
	expected := workload.submissions * max(1, workload.nodes)
	warmupTasks := 5 * max(1, workload.nodes)
	integrationtest.Await(t, ctx, "benchmark warm-up to drain", func() bool {
		state := readWorkloadState(t, ctx, fixture.database)
		return state.Succeeded == warmupTasks && state.Pending == 0 && (workload.nodes == 0 || state.SucceededRuns == 5)
	})

	type admissionMeasurement struct {
		times   []float64
		elapsed time.Duration
		err     error
	}
	admissions := make(chan admissionMeasurement, 1)
	admissionsDone := make(chan struct{})
	defer func() { cancel(); <-admissionsDone }()
	started := time.Now()
	go func() {
		defer close(admissionsDone)
		latencies := make([]float64, 0, workload.submissions)
		for index := range workload.submissions {
			requestStarted := time.Now()
			err := admitReliabilityWorkload(ctx, clients[index%len(clients)], fixture.taskName, definition, fmt.Sprintf("measured-%d", index))
			if err != nil {
				admissions <- admissionMeasurement{err: fmt.Errorf("admission %d: %w", index, err)}
				return
			}
			latencies = append(latencies, milliseconds(time.Since(requestStarted)))
		}
		admissions <- admissionMeasurement{times: latencies, elapsed: time.Since(started)}
	}()

	var admissionTimes []float64
	var admissionElapsed time.Duration
	var peak workloadState
	var engineRSS, workerRSS, engineCPU, workerCPU float64
	var queuePeak int
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case measured := <-admissions:
			if measured.err != nil {
				t.Fatal(measured.err)
			}
			admissionTimes = measured.times
			if len(admissionTimes) != workload.submissions {
				t.Fatalf("only %d of %d benchmark admissions succeeded", len(admissionTimes), workload.submissions)
			}
			admissionElapsed = measured.elapsed
		case <-ticker.C:
			state := readWorkloadState(t, ctx, fixture.database)
			if state.Failed > 0 {
				t.Fatalf("benchmark has %d failed tasks", state.Failed)
			}
			peak.Pending = max(peak.Pending, state.Pending)
			peak.Outbox = max(peak.Outbox, state.Outbox)
			peak.Connections = max(peak.Connections, state.Connections)
			peak.Active = max(peak.Active, state.Active)
			peak.OldestMS = max(peak.OldestMS, state.OldestMS)
			queuePeak = max(queuePeak, sampleWorkloadQueue(t, channel, queueName))
			rss, cpu := sampleWorkloadProcesses(ctx, t, enginePIDs)
			engineRSS, engineCPU = max(engineRSS, rss), max(engineCPU, cpu)
			rss, cpu = sampleWorkloadProcesses(ctx, t, workerPIDs)
			workerRSS, workerCPU = max(workerRSS, rss), max(workerCPU, cpu)
			if len(admissionTimes) == workload.submissions && state.Succeeded == warmupTasks+expected && state.Pending == 0 &&
				(workload.nodes == 0 || state.SucceededRuns == 5+workload.submissions) {
				elapsed := time.Since(started)
				t.Logf("workload=%s submissions=%d nodes=%d replicas=%d workers=%d elapsed=%s admission_elapsed=%s admission_per_s=%.1f tasks_per_s=%.1f",
					workload.name, workload.submissions, workload.nodes, workload.replicas, workload.workers,
					elapsed.Round(time.Millisecond), admissionElapsed.Round(time.Millisecond),
					float64(workload.submissions)/admissionElapsed.Seconds(), float64(expected)/elapsed.Seconds())
				t.Logf("sampled_peaks postgres_connected=%d postgres_active=%d rabbit_ready=%d outbox_unpublished=%d events_pending=%d oldest_event_ms=%.2f engine_rss_mib=%.1f engine_cpu_pct=%.1f worker_rss_mib=%.1f worker_cpu_pct=%.1f",
					peak.Connections, peak.Active, queuePeak, peak.Outbox, peak.Pending, peak.OldestMS, engineRSS, engineCPU, workerRSS, workerCPU)
				reportWorkloadLatencies(t, ctx, fixture.database, elapsed, admissionTimes, engines, workers)
				integrationtest.AssertDatabaseInvariants(t, fixture.database)
				return
			}
		case <-ctx.Done():
			t.Fatal("benchmark did not drain")
		}
	}
}

func (workload reliabilityWorkload) definition(taskName string) *workflow.InlineWorkflowDefinition {
	if workload.nodes == 0 {
		return nil
	}
	ref := workflow.DefinitionReference{Name: taskName, Version: 1}
	nodes := []workflow.WorkflowNode{integrationtest.WorkflowNode("root", ref, "{}")}
	branches := make([]string, 0, workload.nodes-2)
	for index := range workload.nodes - 2 {
		key := fmt.Sprintf("branch-%03d", index)
		nodes = append(nodes, integrationtest.WorkflowNode(key, ref, "{}", "root"))
		branches = append(branches, key)
	}
	nodes = append(nodes, integrationtest.WorkflowNode("join", ref, "{}", branches...))
	return &workflow.InlineWorkflowDefinition{Nodes: nodes, Output: json.RawMessage(`{"$ref":{"source":"node_output","node":"join","pointer":""}}`)}
}

func admitReliabilityWorkload(ctx context.Context, client *workflow.Client, taskName string, definition *workflow.InlineWorkflowDefinition, key string) error {
	var created bool
	var err error
	if definition == nil {
		_, created, err = client.SubmitTask(ctx, workflow.SubmitTaskRequest{
			IdempotencyKey: key, Definition: workflow.DefinitionReference{Name: taskName, Version: 1}, Input: json.RawMessage("{}"),
		})
	} else {
		_, created, err = client.SubmitWorkflow(ctx, workflow.SubmitWorkflowRequest{
			IdempotencyKey: key, InlineDefinition: definition, Input: json.RawMessage("{}"),
		})
	}
	if err == nil && !created {
		return fmt.Errorf("benchmark submission %s was a replay", key)
	}
	return err
}

type workloadState struct {
	Succeeded, Failed, SucceededRuns     int
	Pending, Outbox, Connections, Active int
	OldestMS                             float64
}

func readWorkloadState(t *testing.T, ctx context.Context, database *postgres.Database) workloadState {
	t.Helper()
	var state workloadState
	err := database.ORM().WithContext(ctx).Raw(`
		SELECT
		    (SELECT count(*) FROM tasks WHERE status = 'succeeded'),
		    (SELECT count(*) FROM tasks WHERE status = 'failed'),
		    (SELECT count(*) FROM workflow_runs WHERE status = 'succeeded'),
		    (SELECT count(*) FROM workflow_events WHERE processed_at IS NULL),
		    (SELECT count(*) FROM outbox WHERE published_at IS NULL),
		    (SELECT count(*) FROM pg_stat_activity WHERE application_name = 'workflow-reliability-benchmark'),
		    (SELECT count(*) FROM pg_stat_activity WHERE application_name = 'workflow-reliability-benchmark' AND state = 'active'),
		    COALESCE((SELECT EXTRACT(EPOCH FROM clock_timestamp() - min(created_at)) * 1000
		              FROM workflow_events WHERE processed_at IS NULL), 0)
	`).Row().Scan(&state.Succeeded, &state.Failed, &state.SucceededRuns, &state.Pending, &state.Outbox,
		&state.Connections, &state.Active, &state.OldestMS)
	if err != nil {
		t.Fatal(err)
	}
	return state
}

func sampleWorkloadQueue(t *testing.T, channel *amqp.Channel, name string) int {
	t.Helper()
	queue, err := channel.QueueInspect(name)
	if err != nil {
		t.Fatal(err)
	}
	return queue.Messages
}

func sampleWorkloadProcesses(ctx context.Context, t *testing.T, pids []string) (float64, float64) {
	t.Helper()
	output, err := exec.CommandContext(ctx, "ps", "-p", strings.Join(pids, ","), "-o", "rss=,pcpu=").Output()
	if err != nil {
		t.Fatal(err)
	}
	values := strings.Fields(string(output))
	if len(values) != 2*len(pids) {
		t.Fatalf("process sample omitted workers or engines: %q", output)
	}
	var rss, cpu float64
	for index := 0; index < len(values); index += 2 {
		memory, memoryErr := strconv.ParseFloat(values[index], 64)
		percent, cpuErr := strconv.ParseFloat(values[index+1], 64)
		if memoryErr != nil || cpuErr != nil {
			t.Fatalf("invalid process sample: %q", output)
		}
		rss += memory / 1024
		cpu += percent
	}
	return rss, cpu
}

// Warm-up rows are excluded by submission identity, independent of clock changes.
const measuredWorkloadTasks = `
	WITH measured_tasks AS (
	    SELECT t.id FROM tasks t LEFT JOIN workflow_runs r ON r.id = t.workflow_run_id
	    WHERE COALESCE(t.submission_key, r.submission_key) LIKE 'measured-%'
	)
`

func reportWorkloadLatencies(t *testing.T, ctx context.Context, database *postgres.Database, elapsed time.Duration, admission []float64, engines []*reliabilityEngineProcess, workers []*integrationtest.WorkerProcess) {
	t.Helper()
	type metricSample struct {
		Metric string
		MS     float64
	}
	var samples []metricSample
	err := database.ORM().WithContext(ctx).Raw(measuredWorkloadTasks + `
		SELECT 'dispatch' AS metric, EXTRACT(EPOCH FROM published_at - created_at) * 1000 AS ms
		FROM outbox o JOIN measured_tasks t ON t.id = o.task_id WHERE published_at IS NOT NULL
		UNION ALL
		SELECT 'workflow_completion', EXTRACT(EPOCH FROM finished_at - created_at) * 1000
		FROM workflow_runs WHERE submission_key LIKE 'measured-%' AND finished_at IS NOT NULL
		UNION ALL
		SELECT 'dependency_activation', EXTRACT(EPOCH FROM o.created_at - max(p.updated_at)) * 1000
		FROM workflow_run_edges e
		JOIN workflow_run_nodes sn ON sn.id = e.successor_node_id
		JOIN workflow_run_nodes pn ON pn.id = e.predecessor_node_id
		JOIN tasks p ON p.id = pn.task_id
		JOIN tasks s ON s.id = sn.task_id
		JOIN outbox o ON o.id = s.current_dispatch_id
		JOIN measured_tasks mt ON mt.id = s.id
		GROUP BY o.id
		UNION ALL
		SELECT 'event_ack', EXTRACT(EPOCH FROM processed_at - created_at) * 1000
		FROM workflow_events e JOIN measured_tasks t ON t.id = e.task_id WHERE processed_at IS NOT NULL
	`).Scan(&samples).Error
	if err != nil {
		t.Fatal(err)
	}
	grouped := map[string][]float64{"admission": admission, "claim_handler": claimHandlerTimings(t, ctx, database, engines, workers)}
	for _, sample := range samples {
		grouped[sample.Metric] = append(grouped[sample.Metric], sample.MS)
	}
	for _, name := range []string{"admission", "dispatch", "claim_handler", "dependency_activation", "workflow_completion", "event_ack"} {
		if values := grouped[name]; len(values) > 0 {
			logWorkloadPercentiles(t, name, values)
		}
	}
	var replays, orchestrationRetries int
	err = database.ORM().WithContext(ctx).Raw(measuredWorkloadTasks+`
		SELECT
		    COALESCE((SELECT sum(replay_count) FROM outbox o JOIN measured_tasks t ON t.id = o.task_id), 0),
		    COALESCE((SELECT sum(processing_attempt_count) FROM workflow_events e JOIN measured_tasks t ON t.id = e.task_id), 0)
	`).Row().Scan(&replays, &orchestrationRetries)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("event_acks=%d event_acks_per_s=%.1f dispatch_reconciliations=%d orchestration_retries=%d",
		len(grouped["event_ack"]), float64(len(grouped["event_ack"]))/elapsed.Seconds(), replays, orchestrationRetries)
}

func claimHandlerTimings(t *testing.T, ctx context.Context, database *postgres.Database, engines []*reliabilityEngineProcess, workers []*integrationtest.WorkerProcess) []float64 {
	t.Helper()
	handlers := make(map[string]int64)
	for _, worker := range workers {
		file, err := os.Open(worker.MarkerPath() + ".timings")
		if err != nil {
			t.Fatal(err)
		}
		scanner := bufio.NewScanner(file)
		for scanner.Scan() {
			var attemptID string
			var start int64
			if _, err := fmt.Sscan(scanner.Text(), &attemptID, &start); err != nil {
				_ = file.Close()
				t.Fatal(err)
			}
			handlers[attemptID] = start
		}
		err = scanner.Err()
		_ = file.Close()
		if err != nil {
			t.Fatal(err)
		}
	}
	// The actual engine logs the durable claim after its transaction returns.
	// Worker and engine process timestamps use the same host wall clock.
	claimTimes := make(map[string]int64)
	for _, engine := range engines {
		file, err := os.Open(engine.logPath)
		if err != nil {
			t.Fatal(err)
		}
		scanner := bufio.NewScanner(file)
		for scanner.Scan() {
			var entry struct {
				Message string    `json:"msg"`
				Attempt string    `json:"attempt_id"`
				Time    time.Time `json:"time"`
			}
			if json.Unmarshal(scanner.Bytes(), &entry) == nil && entry.Message == "task claimed" {
				claimTimes[entry.Attempt] = entry.Time.UnixMicro()
			}
		}
		err = scanner.Err()
		_ = file.Close()
		if err != nil {
			t.Fatal(err)
		}
	}
	var claims []string
	err := database.ORM().WithContext(ctx).Raw(measuredWorkloadTasks + `
		SELECT a.id FROM attempts a JOIN measured_tasks t ON t.id = a.task_id
	`).Scan(&claims).Error
	if err != nil {
		t.Fatal(err)
	}
	result := make([]float64, 0, len(claims))
	for _, id := range claims {
		claimedAt, claimed := claimTimes[id]
		handlerStarted, started := handlers[id]
		if !claimed || !started {
			t.Fatalf("claim %s has an incomplete host timing pair", id)
		}
		if handlerStarted < claimedAt {
			t.Logf("claim-to-handler percentiles unavailable: host clock stepped backwards during workload")
			return nil
		}
		result = append(result, float64(handlerStarted-claimedAt)/1000)
	}
	return result
}

func logWorkloadPercentiles(t *testing.T, name string, values []float64) {
	t.Helper()
	slices.Sort(values)
	if len(values) < 20 {
		t.Logf("latency_ms %s n=%d p50=%.3f", name, len(values), values[(len(values)-1)/2])
		return
	}
	p := func(quantile float64) float64 { return values[int(math.Ceil(float64(len(values))*quantile))-1] }
	t.Logf("latency_ms %s n=%d p50=%.3f p95=%.3f p99=%.3f", name, len(values), p(.50), p(.95), p(.99))
}

func milliseconds(duration time.Duration) float64 {
	return float64(duration) / float64(time.Millisecond)
}
