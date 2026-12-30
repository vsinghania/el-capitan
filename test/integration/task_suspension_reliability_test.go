//go:build integration && reliability

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/integrationtest"
	"github.com/vsinghania/el-capitan/internal/workerwire"
	"github.com/vsinghania/el-capitan/sdk/go"
)

const (
	reliabilityCheckpoint = `{"stage":1}`
	reliabilityResume     = `["approved",null,9223372036854775807]`
)

func TestEngineProcessRestartsAfterSuspensionAndResumeCommit(t *testing.T) {
	binary := buildReliabilityEngine(t)
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	brokerURL := os.Getenv("TEST_BROKER_URL")
	broker := integrationtest.NewTCPPartition(t, brokerURL, "5672")
	contract := integrationtest.DefaultContract(integrationtest.TaskName())
	contract.Policy.TaskTimeout = time.Minute
	fixture := newReliabilityFixtureForContract(t, brokerURL, contract)
	first := startReliabilityEngine(t, ctx, binary, fixture.options.URL, broker.URL)
	workerEndpoint, suspendResponse := holdCommittedResponse(t, first.endpoint, workerwire.SuspendPath)
	stop, done := fixture.startWorker(t, ctx, workerEndpoint, "suspending-worker", suspendReliabilityTask)
	node := fixture.submit(t, ctx, first.endpoint)
	suspension := receiveCommittedResponse[workerwire.SuspensionResult](t, ctx, suspendResponse)
	first.stop(t, syscall.SIGKILL)
	suspendResponse.drop()
	stop()
	integrationtest.AwaitCleanup(t, done)

	// Age both anchors equally while the engine is down. The old deadline
	// passes during the wait, with the original remaining budget intact.
	integrationtest.ExecSQL(t, fixture.database, `
		UPDATE task_suspensions SET suspended_at = suspended_at - interval '5 minutes' WHERE id = ?
	`, suspension.SuspensionID)
	integrationtest.ExecSQL(t, fixture.database, `
		UPDATE tasks SET task_deadline_at = task_deadline_at - interval '5 minutes' WHERE id = ?
	`, node.TaskID)
	var anchor, suspendedAt time.Time
	err := fixture.database.ORM().Raw(`
		SELECT t.task_deadline_at, s.suspended_at
		FROM tasks t JOIN task_suspensions s ON t.active_suspension_id = s.id WHERE t.id = ?
	`, node.TaskID).Row().Scan(&anchor, &suspendedAt)
	if err != nil || !anchor.After(suspendedAt) {
		t.Fatalf("paused budget: deadline %s, suspension %s, %v", anchor, suspendedAt, err)
	}

	second := startReliabilityEngine(t, ctx, binary, fixture.options.URL, broker.URL)
	client := integrationtest.Client(t, second.endpoint, fixture.actor.Key)
	fixture.requireSuspended(t, ctx, client, node.TaskID, suspension.SuspensionID)
	var replay workerwire.SuspensionResult
	integrationtest.Request(t, ctx, second.endpoint, fixture.actor.Key, http.MethodPost, workerwire.SuspendPath,
		suspendResponse.committed.request, http.StatusOK, &replay)
	if suspension.SuspensionID == "" || replay != suspension {
		t.Fatalf("suspension replay changed the committed outcome: %+v, %+v", suspension, replay)
	}

	// Prevent AMQP publication before issuing the resume. The proxy holds
	// the successful HTTP reply independently of the broker partition.
	broker.SetOnline(false)
	resumePath := "/v1/tasks/" + node.TaskID + "/suspensions/" + suspension.SuspensionID + "/resume"
	resumeEndpoint, resumeResponse := holdCommittedResponse(t, second.endpoint, resumePath)
	resumeClient := integrationtest.Client(t, resumeEndpoint, fixture.actor.Key)
	request := reliabilityResumeRequest()
	resumeErr := make(chan error, 1)
	go func() {
		_, err := resumeClient.ResumeTask(ctx, node.TaskID, suspension.SuspensionID, request)
		resumeErr <- err
	}()
	resumed := receiveCommittedResponse[elcapitan.TaskSuspensionTransition](t, ctx, resumeResponse)
	fixture.requireQueuedResume(t, ctx, client, node.TaskID, resumed)
	second.stop(t, syscall.SIGKILL)
	resumeResponse.drop()
	select {
	case err := <-resumeErr:
		integrationtest.CheckAPIError(t, err, http.StatusBadGateway, "")
	case <-ctx.Done():
		t.Fatal("client did not observe the lost response")
	}

	third := startReliabilityEngine(t, ctx, binary, fixture.options.URL, broker.URL)
	client = integrationtest.Client(t, third.endpoint, fixture.actor.Key)
	fixture.requireQueuedResume(t, ctx, client, node.TaskID, resumed)
	replayed, err := client.ResumeTask(ctx, node.TaskID, suspension.SuspensionID, request)
	if err != nil || replayed != resumed {
		t.Fatalf("resume replay: %+v, want %+v, error %v", replayed, resumed, err)
	}
	history, err := client.GetTaskSuspension(ctx, node.TaskID, suspension.SuspensionID)
	if err != nil || history.ResumedAt == nil {
		t.Fatalf("resumed history: %+v %v", history, err)
	}
	var deadline time.Time
	err = fixture.database.ORM().Raw("SELECT task_deadline_at FROM tasks WHERE id = ?", node.TaskID).Row().Scan(&deadline)
	wantDeadline := history.ResumedAt.Add(anchor.Sub(suspendedAt))
	if err != nil || !deadline.Equal(wantDeadline) {
		t.Fatalf("restarted task deadline: %s, want %s, error %v", deadline, wantDeadline, err)
	}
	broker.SetOnline(true)
	fixture.finishResume(t, ctx, third.endpoint, node, resumed)
	third.stop(t, syscall.SIGTERM)
}

func TestRabbitMQRestartsWhileResumeTransactionIsOpen(t *testing.T) {
	if os.Getenv("WORKFLOW_TEST_RESUME_BROKER_RESTART") != "1" {
		t.Skip("run make test-workflow-fault-injection for a disposable RabbitMQ instance")
	}
	binary := buildReliabilityEngine(t)
	container, brokerURL := integrationtest.StartBroker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Second)
	defer cancel()
	fixture := newReliabilityFixture(t, brokerURL)
	engine := startReliabilityEngine(t, ctx, binary, fixture.options.URL, brokerURL)
	client := integrationtest.Client(t, engine.endpoint, fixture.actor.Key)
	stop, done := fixture.startWorker(t, ctx, engine.endpoint, "suspending-worker", suspendReliabilityTask)
	node := fixture.submit(t, ctx, engine.endpoint)
	suspended := awaitReliabilityTask(t, ctx, client, node.TaskID, elcapitan.TaskStatusSuspended)
	stop()
	integrationtest.AwaitCleanup(t, done)

	integrationtest.ExecSQL(t, fixture.database, `
		CREATE FUNCTION hold_resume_dispatch() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
		    PERFORM pg_advisory_xact_lock(hashtext(TG_TABLE_SCHEMA), 601106);
		    RETURN NEW;
		END
		$$;
		CREATE TRIGGER hold_resume_dispatch BEFORE INSERT ON outbox
		    FOR EACH ROW EXECUTE FUNCTION hold_resume_dispatch()
	`)
	lock := fixture.database.ORM().WithContext(ctx).Begin()
	defer lock.Rollback()
	if err := lock.Exec("SELECT pg_advisory_xact_lock(hashtext(current_schema()), 601106)").Error; err != nil {
		t.Fatal(err)
	}

	type resumeResult struct {
		transition elcapitan.TaskSuspensionTransition
		err        error
	}
	results := make(chan resumeResult, 1)
	suspensionID := suspended.ActiveSuspension.ID
	go func() {
		transition, err := client.ResumeTask(ctx, node.TaskID, suspensionID, reliabilityResumeRequest())
		results <- resumeResult{transition: transition, err: err}
	}()
	integrationtest.Await(t, ctx, "resume blocked inside its outbox transaction", func() bool {
		var waiting bool
		err := fixture.database.ORM().WithContext(ctx).Raw(`
			SELECT EXISTS (
			    SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND objid = 601106 AND NOT granted
			        AND classid::bigint = (hashtext(current_schema())::bigint & 4294967295)
			)
		`).Row().Scan(&waiting)
		if err != nil {
			t.Fatal(err)
		}
		return waiting
	})
	fixture.requireSuspended(t, ctx, client, node.TaskID, suspensionID)
	integrationtest.BrokerCommand(t, ctx, nil, "exec", container, "rabbitmqctl", "stop_app")
	if err := lock.Rollback().Error; err != nil {
		t.Fatal(err)
	}

	var resumed elcapitan.TaskSuspensionTransition
	select {
	case result := <-results:
		if result.err != nil {
			t.Fatal(result.err)
		}
		resumed = result.transition
	case <-ctx.Done():
		t.Fatal("resume did not commit with RabbitMQ stopped")
	}
	fixture.requireQueuedResume(t, ctx, client, node.TaskID, resumed)
	integrationtest.BrokerCommand(t, ctx, nil, "exec", container, "rabbitmqctl", "start_app")
	fixture.finishResume(t, ctx, engine.endpoint, node, resumed)
}

func TestReliabilityResumeWaitingForTaskLockCannotOvertakeExpiration(t *testing.T) {
	binary := buildReliabilityEngine(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	contract := integrationtest.DefaultContract(integrationtest.TaskName())
	contract.Policy.TaskTimeout = time.Minute
	fixture := newReliabilityFixtureForContract(t, os.Getenv("TEST_BROKER_URL"), contract)
	first := startReliabilityEngine(t, ctx, binary, fixture.options.URL, fixture.brokerURL, "EXECUTION_SUSPENSION_EXPIRY_INTERVAL=25ms")
	second := startReliabilityEngine(t, ctx, binary, fixture.options.URL, fixture.brokerURL, "EXECUTION_SUSPENSION_EXPIRY_INTERVAL=25ms")
	client := integrationtest.Client(t, first.endpoint, fixture.actor.Key)
	other := integrationtest.Client(t, second.endpoint, fixture.actor.Key)
	stop, done := fixture.startWorker(t, ctx, second.endpoint, "timed-suspension-worker",
		func(context.Context, elcapitan.Task) (elcapitan.HandlerResult, error) {
			return elcapitan.Suspend(elcapitan.Suspension{
				Checkpoint: json.RawMessage(reliabilityCheckpoint), Request: json.RawMessage("null"),
				Timeout: new(4 * time.Second),
			}), nil
		})
	node := fixture.submit(t, ctx, first.endpoint)
	waiting := awaitReliabilityTask(t, ctx, client, node.TaskID, elcapitan.TaskStatusSuspended)
	stop()
	integrationtest.AwaitCleanup(t, done)
	if waiting.ActiveSuspension == nil || waiting.ActiveSuspension.ExpiresAt == nil {
		t.Fatal("timed suspension did not retain its expiry")
	}

	lock := fixture.database.ORM().WithContext(ctx).Begin()
	defer lock.Rollback()
	if err := lock.Exec("SELECT id FROM tasks WHERE id = ? FOR UPDATE", node.TaskID).Error; err != nil {
		t.Fatal(err)
	}
	var holder int
	if err := lock.Raw("SELECT pg_backend_pid()").Row().Scan(&holder); err != nil {
		t.Fatal(err)
	}
	suspension := waiting.ActiveSuspension
	resumeErr := make(chan error, 1)
	go func() {
		_, err := other.ResumeTask(ctx, node.TaskID, suspension.ID, reliabilityResumeRequest())
		resumeErr <- err
	}()
	integrationtest.Await(t, ctx, "resume waits on task row before suspension expiry", func() bool {
		var blocked, expired bool
		err := fixture.database.ORM().WithContext(ctx).Raw(`
			SELECT EXISTS (
			    SELECT 1 FROM pg_stat_activity a WHERE ? = ANY(pg_blocking_pids(a.pid))
			), clock_timestamp() >= ?
		`, holder, *suspension.ExpiresAt).Row().Scan(&blocked, &expired)
		if err != nil || expired {
			t.Fatalf("resume did not enter transaction before expiry: %v", err)
		}
		return blocked
	})
	integrationtest.Await(t, ctx, "database clock reaches suspension expiry", func() bool {
		return !integrationtest.DatabaseTime(t, fixture.database).Before(*suspension.ExpiresAt)
	})
	if err := lock.Rollback().Error; err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-resumeErr:
		integrationtest.CheckAPIError(t, err, http.StatusConflict, "interaction_conflict")
	case <-ctx.Done():
		t.Fatal("resume did not reconcile after the task lock was released")
	}
	failed := awaitReliabilityTask(t, ctx, client, node.TaskID, elcapitan.TaskStatusFailed)
	history, err := client.GetTaskSuspension(ctx, node.TaskID, suspension.ID)
	if err != nil || history.Status != "expired" || history.ResumeInput != nil || failed.ErrorCode != "suspension_timeout" ||
		failed.SuspensionCount != 1 || failed.FailureCount != 0 || failed.AttemptCount != 1 {
		t.Fatalf("expiration and resume did not resolve exclusively: %+v, %+v, %v", history, failed, err)
	}
	fixture.assertRecords(t, node.TaskID, 1, 1)
	awaitReliabilityRun(t, ctx, client, failed.WorkflowRunID, elcapitan.WorkflowRunFailed, "")
	integrationtest.AssertDatabaseInvariants(t, fixture.database)
}

type committedExchange struct {
	request  json.RawMessage
	response []byte
}

type heldCommitResponse struct {
	ready     chan committedExchange
	release   chan struct{}
	drop      func()
	committed committedExchange
}

type commitRequestContextKey struct{}

func holdCommittedResponse(t *testing.T, endpoint, path string) (string, *heldCommitResponse) {
	t.Helper()
	target, err := url.Parse(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	held := &heldCommitResponse{ready: make(chan committedExchange, 1), release: make(chan struct{})}
	held.drop = sync.OnceFunc(func() { close(held.release) })
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.ErrorHandler = func(writer http.ResponseWriter, _ *http.Request, _ error) {
		writer.WriteHeader(http.StatusBadGateway)
	}
	proxy.ModifyResponse = func(response *http.Response) error {
		request, intercept := response.Request.Context().Value(commitRequestContextKey{}).(json.RawMessage)
		if !intercept || response.StatusCode != http.StatusOK {
			return nil
		}
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		if err != nil {
			return err
		}
		select {
		case held.ready <- committedExchange{request: request, response: body}:
		case <-held.release:
		}
		select {
		case <-held.release:
		case <-response.Request.Context().Done():
		}
		return errors.New("test proxy withheld a committed response")
	}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == http.MethodPost && request.URL.Path == path {
			body, err := io.ReadAll(request.Body)
			if err != nil {
				writer.WriteHeader(http.StatusBadRequest)
				return
			}
			_ = request.Body.Close()
			request.Body = io.NopCloser(bytes.NewReader(body))
			request = request.WithContext(context.WithValue(request.Context(), commitRequestContextKey{}, json.RawMessage(body)))
		}
		proxy.ServeHTTP(writer, request)
	}))
	t.Cleanup(func() { held.drop(); server.Close() })
	return server.URL, held
}

func receiveCommittedResponse[T any](t *testing.T, ctx context.Context, held *heldCommitResponse) T {
	t.Helper()
	var result T
	select {
	case held.committed = <-held.ready:
		if err := json.Unmarshal(held.committed.response, &result); err != nil {
			t.Fatal(fmt.Errorf("decode withheld response: %w", err))
		}
	case <-ctx.Done():
		t.Fatal("proxy did not observe a successful committed response")
	}
	return result
}
