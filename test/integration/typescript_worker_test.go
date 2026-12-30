//go:build integration && reliability

package integration

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/integrationtest"
	"github.com/vsinghania/el-capitan/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/workerwire"
	"github.com/vsinghania/el-capitan/sdk/go"
	"github.com/vsinghania/el-capitan/sdk/go/stdlib"
)

const interopTaskName = "phase3.interop"

func TestTypeScriptWorkerIndependentConsumer(t *testing.T) {
	script := os.Getenv("TEST_TYPESCRIPT_WORKER_SCRIPT")
	if script == "" {
		t.Fatal("run make test-typescript-worker-integration to install the npm consumer")
	}
	binary := buildReliabilityEngine(t)
	container, broker := integrationtest.StartBroker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Second)
	defer cancel()
	database, options := postgrestest.New(t, true)
	actor := integrationtest.NewActor(t, database, "typescript-worker")
	workerBroker := provisionTypeScriptWorkerBroker(t, ctx, container, broker, string(actor.Scope.TenantID))
	partition := integrationtest.NewTCPPartition(t, workerBroker, "5672")
	globalVersion := installTypeScriptSHA256(t, ctx, integrationtest.DefinitionService(t, database))
	engine := startReliabilityEngine(t, ctx, binary, options.URL, broker,
		"EXECUTION_LEASE=1200ms", "EXECUTION_HEARTBEAT_INTERVAL=200ms", "EXECUTION_RECOVERY_INTERVAL=25ms",
		"EXECUTION_RETRY_INTERVAL=25ms")
	client := integrationtest.Client(t, engine.endpoint, actor.Key)
	version, created, err := client.RegisterTaskDefinition(ctx, elcapitan.RegisterTaskDefinitionRequest{
		IdempotencyKey: "worker-contract", Name: interopTaskName, InputSchema: json.RawMessage("true"),
		OutputSchema: json.RawMessage("true"), CheckpointSchema: json.RawMessage("true"),
		Suspension:             &elcapitan.SuspensionSchemas{RequestSchema: json.RawMessage("true"), ResumeInputSchema: json.RawMessage("true")},
		DefaultExecutionPolicy: &elcapitan.TaskDefinitionPolicyOverrides{MaxAttempts: new(3), RetryBaseMS: new(int64(25)), RetryCapMS: new(int64(25))},
	})
	if err != nil || !created {
		t.Fatalf("register worker contract: created=%t err=%v", created, err)
	}
	ref := elcapitan.DefinitionReference{Name: interopTaskName, Version: version.Version}
	globalRef := stdlib.SHA256Handler{}.Metadata().Definition
	queue := workerwire.ReadyQueue(string(actor.Scope.TenantID), version.ID)
	shaQueue := workerwire.ReadyQueue(string(actor.Scope.TenantID), globalVersion.ID)

	node := startTypeScriptWorker(t, ctx, script, engine.endpoint, actor.Key, partition.URL, "node-first",
		"SDK_CONTENT_HASH="+version.ContentHash)
	integrationtest.AwaitConsumers(t, ctx, broker, queue, 1)
	integrationtest.AwaitConsumers(t, ctx, broker, shaQueue, 1)
	nodeHash := submitTypeScriptWorkerTask(t, ctx, client, globalRef, "node-sha256", `{"value":"Workflow 🔧"}`)
	hashResult := awaitReliabilityTask(t, ctx, client, nodeHash, elcapitan.TaskStatusSucceeded).Result

	taskID := submitTypeScriptWorkerTask(t, ctx, client, ref, "node-dependency", `{"action":"dependency"}`)
	if result := awaitReliabilityTask(t, ctx, client, taskID, elcapitan.TaskStatusSucceeded).Result; string(result) != `{"dependency":"injected"}` {
		t.Fatalf("Node handler instance lost its injected dependency: %s", result)
	}

	taskID = submitTypeScriptFromNode(t, ctx, script, engine.endpoint, actor.Key, "node-retry", "retry")
	retried := awaitReliabilityTask(t, ctx, client, taskID, elcapitan.TaskStatusSucceeded)
	if retried.AttemptCount != 2 || retried.FailureCount != 1 || string(retried.Result) != `{"retried":true}` {
		t.Fatalf("retryable Node handler failure: attempts=%d failures=%d", retried.AttemptCount, retried.FailureCount)
	}
	taskID = submitTypeScriptWorkerTask(t, ctx, client, ref, "node-permanent", `{"action":"permanent"}`)
	failed := awaitReliabilityTask(t, ctx, client, taskID, elcapitan.TaskStatusFailed)
	if failed.AttemptCount != 1 || failed.ErrorCode != "permanent_failure" {
		t.Fatalf("permanent Node handler failure: attempts=%d code=%s", failed.AttemptCount, failed.ErrorCode)
	}
	timed, created, err := client.SubmitTask(ctx, elcapitan.SubmitTaskRequest{
		IdempotencyKey:  "node-timeout",
		Definition:      ref,
		Input:           json.RawMessage(`{"action":"task_timeout"}`),
		ExecutionPolicy: &elcapitan.TaskDefinitionPolicyOverrides{TaskTimeoutMS: new(int64(800))},
	})
	if err != nil || !created {
		t.Fatalf("submit timed task: %t %v", created, err)
	}
	timeout := awaitReliabilityTask(t, ctx, client, timed.ID, elcapitan.TaskStatusFailed)
	if timeout.ErrorCode != "task_timeout" || timeout.AttemptCount != 1 {
		t.Fatalf("Node timeout: %+v", timeout)
	}
	integrationtest.Await(t, ctx, "Node handler received cancellation", func() bool {
		log, err := os.ReadFile(node.logPath)
		return err == nil && strings.Contains(string(log), "task timeout signal received")
	})
	// Split the broker connection while a committed assignment still owns its HTTP lease.
	taskID = submitTypeScriptWorkerTask(t, ctx, client, ref, "node-broker-partition", `{"action":"delay","delay_ms":1700}`)
	awaitReliabilityTask(t, ctx, client, taskID, elcapitan.TaskStatusRunning)
	partition.SetOnline(false)
	delayed := awaitReliabilityTask(t, ctx, client, taskID, elcapitan.TaskStatusSucceeded)
	if delayed.AttemptCount != 1 || string(delayed.Result) != `{"delayed":true}` {
		t.Fatalf("owned assignment did not survive a broker partition")
	}
	partition.SetOnline(true)
	integrationtest.AwaitConsumers(t, ctx, broker, queue, 1)

	nodeSuspended := submitTypeScriptWorkerTask(t, ctx, client, ref, "node-suspended", `{"action":"suspend"}`)
	nodeWaiting := awaitReliabilityTask(t, ctx, client, nodeSuspended, elcapitan.TaskStatusSuspended)
	checkpointTask := submitTypeScriptWorkerTask(t, ctx, client, ref, "node-checkpoint", `{"action":"checkpoint_hold"}`)
	integrationtest.Await(t, ctx, "both Node checkpoints persisted", func() bool {
		task, err := client.GetTask(ctx, checkpointTask)
		return err == nil && task.Status == elcapitan.TaskStatusRunning && task.CheckpointRevision == 2
	})
	node.stop(t, syscall.SIGKILL)
	integrationtest.AwaitConsumers(t, ctx, broker, queue, 0)

	goStop, goDone := integrationtest.StartWorker(t, ctx, elcapitan.WorkerOptions{
		ServiceURL: engine.endpoint, APIKey: actor.Key, BrokerURL: workerBroker, WorkerID: "go-replacement",
		Handlers: []elcapitan.TaskHandler{
			integrationtest.NewHandler(ref, executeTypeScriptInteropGo), stdlib.SHA256Handler{},
		},
	})
	integrationtest.AwaitConsumers(t, ctx, broker, queue, 1)
	recovered := awaitReliabilityTask(t, ctx, client, checkpointTask, elcapitan.TaskStatusSucceeded)
	if recovered.AttemptCount != 2 || string(recovered.Result) != `{"checkpoint":{"recovery":"second"}}` {
		t.Fatalf("Go worker did not recover the TypeScript checkpoint")
	}
	history, err := client.ListTaskAttempts(ctx, checkpointTask, elcapitan.ListTaskAttemptsOptions{})
	if err != nil || len(history.Items) != 2 || history.Items[0].FencingToken != 1 || history.Items[1].FencingToken != 2 ||
		history.Items[0].ID == history.Items[1].ID || history.Items[1].WorkerID != "go-replacement" {
		t.Fatalf("checkpoint recovery kept the wrong attempt ownership: %+v %v", history, err)
	}
	resumeTypeScriptWorkerTask(t, ctx, client, nodeWaiting)
	finished := awaitReliabilityTask(t, ctx, client, nodeSuspended, elcapitan.TaskStatusSucceeded)
	if string(finished.Result) != `{"checkpoint":{"suspended":"typescript"},"resumed":null}` {
		t.Fatalf("Go worker received wrong TypeScript suspension state")
	}
	requireTypeScriptResumeAcknowledged(t, ctx, client, nodeWaiting)

	goHash := submitTypeScriptWorkerTask(t, ctx, client, globalRef, "go-sha256", `{"value":"Workflow 🔧"}`)
	if result := awaitReliabilityTask(t, ctx, client, goHash, elcapitan.TaskStatusSucceeded).Result; string(result) != string(hashResult) {
		t.Fatal("Go and TypeScript built-in SHA-256 results differ")
	}
	goSuspended := submitTypeScriptFromNode(t, ctx, script, engine.endpoint, actor.Key, "go-suspended", "suspend")
	goWaiting := awaitReliabilityTask(t, ctx, client, goSuspended, elcapitan.TaskStatusSuspended)
	goStop()
	<-goDone

	node = startTypeScriptWorker(t, ctx, script, engine.endpoint, actor.Key, workerBroker, "node-replacement")
	integrationtest.AwaitConsumers(t, ctx, broker, queue, 1)
	resumeTypeScriptWorkerTask(t, ctx, client, goWaiting)
	finished = awaitReliabilityTask(t, ctx, client, goSuspended, elcapitan.TaskStatusSucceeded)
	if string(finished.Result) != `{"checkpoint":{"suspended":"go"},"resumed":null}` {
		t.Fatal("TypeScript worker received wrong Go suspension state")
	}
	requireTypeScriptResumeAcknowledged(t, ctx, client, goWaiting)
	node.stop(t, syscall.SIGTERM)
	integrationtest.AwaitConsumers(t, ctx, broker, queue, 0)
	faultFixture := typeScriptWorkerFaultFixture{
		script: script, endpoint: engine.endpoint, restricted: workerBroker, broker: broker, queue: queue,
		versionID: version.ID, database: database, actor: actor, ref: ref, client: client,
	}
	t.Run("durable_faults", func(t *testing.T) { faultFixture.verifyFaults(t, ctx) })
	t.Run("shared_capacity_with_go", func(t *testing.T) { verifySharedCapacityWithGo(t, ctx, faultFixture) })
	t.Run("broker_ack_timeout", func(t *testing.T) { verifyAcknowledgementTimeout(t, ctx, faultFixture, container) })
	t.Run("claim_session_loss", func(t *testing.T) { faultFixture.verifyLostClaimAcrossBrokerDisconnect(t, ctx) })
	t.Run("revocation_and_shutdown", func(t *testing.T) { faultFixture.verifyRevocationAndShutdown(t, ctx) })
	t.Run("broker_setup_cancellation", func(t *testing.T) { faultFixture.verifyInterruptedBrokerSetup(t, ctx) })
	t.Run("verified_amqps_and_multiple_instances", func(t *testing.T) { verifySecureTypeScriptBroker(t, ctx, faultFixture) })
	integrationtest.AssertDatabaseInvariants(t, database)
}

func executeTypeScriptInteropGo(ctx context.Context, task elcapitan.Task) (elcapitan.HandlerResult, error) {
	if task.PendingResume != nil {
		if err := task.Checkpoint(ctx, elcapitan.CheckpointRequest{State: json.RawMessage("true"), ConsumeResumeInput: true}); err != nil {
			return elcapitan.HandlerResult{}, err
		}
		return elcapitan.Success(json.RawMessage(`{"checkpoint":` + string(task.CheckpointState) + `,"resumed":` + string(task.PendingResume.Input) + "}")), nil
	}
	if task.CheckpointRevision == 2 && string(task.Input) == `{"action":"checkpoint_hold"}` {
		return elcapitan.Success(json.RawMessage(`{"checkpoint":` + string(task.CheckpointState) + "}")), nil
	}
	if string(task.Input) == `{"action":"suspend"}` {
		return elcapitan.Suspend(elcapitan.Suspension{Checkpoint: json.RawMessage(`{"suspended":"go"}`), Request: json.RawMessage("true")}), nil
	}
	return elcapitan.HandlerResult{}, elcapitan.Permanent(errors.New("unexpected interoperability task"))
}

func installTypeScriptSHA256(t *testing.T, ctx context.Context, service taskdefinition.IService) taskdefinition.Version {
	t.Helper()
	manifest := stdlib.SHA256Manifest()
	policy := manifest.DefaultExecutionPolicy
	version, _, err := service.InstallGlobal(ctx, taskdefinition.RegisterRequest{
		Key: "builtin:data.sha256:1", Name: manifest.Name, InputSchema: manifest.InputSchema, OutputSchema: manifest.OutputSchema,
		Policy: taskpolicy.Overrides{
			MaxAttempts: &policy.MaxAttempts, MaxSuspensions: &policy.MaxSuspensions,
			AttemptTimeout: new(time.Duration(policy.AttemptTimeoutMS) * time.Millisecond),
			RetryBase:      new(time.Duration(policy.RetryBaseMS) * time.Millisecond),
			RetryCap:       new(time.Duration(policy.RetryCapMS) * time.Millisecond),
		},
	}, manifest.Version)
	if err != nil {
		t.Fatal(err)
	}
	return version
}

func provisionTypeScriptWorkerBroker(t *testing.T, ctx context.Context, container, broker, tenantID string) string {
	t.Helper()
	script, err := os.ReadFile("../../scripts/tenant-broker-permissions.sh")
	if err != nil {
		t.Fatal(err)
	}
	user, password := "worker-"+tenantID, rand.Text()
	integrationtest.BrokerCommand(t, ctx, nil, "exec", container, "rabbitmqctl", "add_user", user, password)
	integrationtest.BrokerCommand(t, ctx, script, "exec", "--interactive", container, "sh", "-s", "--", "/", user, tenantID)
	restricted, err := url.Parse(broker)
	if err != nil {
		t.Fatal("invalid broker fixture URL")
	}
	restricted.User = url.UserPassword(user, password)
	return restricted.String()
}

func submitTypeScriptWorkerTask(t *testing.T, ctx context.Context, client *elcapitan.Client, ref elcapitan.DefinitionReference, key, input string) string {
	t.Helper()
	task, created, err := client.SubmitTask(ctx, elcapitan.SubmitTaskRequest{IdempotencyKey: key, Definition: ref, Input: json.RawMessage(input)})
	if err != nil || !created {
		t.Fatalf("task submission: created=%t err=%v", created, err)
	}
	return task.ID
}

func submitTypeScriptFromNode(t *testing.T, ctx context.Context, script, endpoint, key, operation, action string) string {
	t.Helper()
	command := exec.CommandContext(ctx, "node", script, "submit", operation, action)
	command.Env = append(os.Environ(), "SDK_ENDPOINT="+endpoint, "SDK_API_KEY="+key)
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("TypeScript task submission: %v\n%s", err, output)
	}
	return strings.TrimSpace(string(output))
}

func resumeTypeScriptWorkerTask(t *testing.T, ctx context.Context, client *elcapitan.Client, task elcapitan.TaskExecution) {
	t.Helper()
	if task.ActiveSuspension == nil {
		t.Fatal("missing active suspension")
	}
	_, err := client.ResumeTask(ctx, task.ID, task.ActiveSuspension.ID, elcapitan.ResumeTaskRequest{
		IdempotencyKey: "resume-" + task.ID, Input: json.RawMessage("null"),
	})
	if err != nil {
		t.Fatal(err)
	}
}

func requireTypeScriptResumeAcknowledged(t *testing.T, ctx context.Context, client *elcapitan.Client, task elcapitan.TaskExecution) {
	t.Helper()
	history, err := client.GetTaskSuspension(ctx, task.ID, task.ActiveSuspension.ID)
	if err != nil || history.ResumeInputAcknowledgedAt == nil || string(history.ResumeInput) != "null" {
		t.Fatalf("resume input was not durably acknowledged: %v", err)
	}
}

type typeScriptWorkerProcess struct {
	command *exec.Cmd
	logPath string
	done    chan struct{}
	err     error
}

func startTypeScriptWorker(t *testing.T, ctx context.Context, script, endpoint, key, broker, workerID string, extraEnv ...string) *typeScriptWorkerProcess {
	t.Helper()
	logPath := filepath.Join(t.TempDir(), "worker.log")
	log, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	command := exec.CommandContext(ctx, "node", script)
	command.Env = append(os.Environ(), "SDK_ENDPOINT="+endpoint, "SDK_API_KEY="+key, "SDK_BROKER_URL="+broker, "SDK_WORKER_ID="+workerID)
	command.Env = append(command.Env, extraEnv...)
	command.Stdout, command.Stderr = log, log
	err = command.Start()
	_ = log.Close()
	if err != nil {
		t.Fatal(err)
	}
	process := &typeScriptWorkerProcess{command: command, logPath: logPath, done: make(chan struct{})}
	go func() {
		process.err = command.Wait()
		close(process.done)
	}()
	t.Cleanup(func() {
		select {
		case <-process.done:
		default:
			_ = command.Process.Kill()
			<-process.done
		}
		if t.Failed() {
			data, _ := os.ReadFile(process.logPath)
			t.Logf("Node worker events:\n%s", data)
		}
	})
	return process
}

func (process *typeScriptWorkerProcess) stop(t *testing.T, signal syscall.Signal) {
	t.Helper()
	if err := process.command.Process.Signal(signal); err != nil {
		t.Fatal(err)
	}
	select {
	case <-process.done:
		if signal == syscall.SIGTERM && process.err != nil {
			t.Fatalf("worker did not shut down cleanly: %v", process.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Node worker did not stop")
	}
}
