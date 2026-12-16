package workflow

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/vsinghania/workflow-engine/worker-sdk/go/internal/protocol"
)

func TestCheckpointCopiesSerializeAndReplayIdentically(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started, release := make(chan struct{}), make(chan struct{})
		var attempts [][]byte
		transport := workerTestTransport(func(request *http.Request) (*http.Response, error) {
			raw, err := io.ReadAll(request.Body)
			if err != nil {
				return nil, err
			}
			attempts = append(attempts, raw)
			switch len(attempts) {
			case 1:
				close(started)
				<-release
				return nil, errors.New("lost committed response")
			case 2:
				return checkpointReply(8), nil
			case 3:
				return checkpointReply(9), nil
			default:
				t.Errorf("unexpected checkpoint request")
				return &http.Response{StatusCode: http.StatusConflict, Body: http.NoBody}, nil
			}
		})
		manager := newCheckpointManager(t.Context(), workerAPIClient{engineHTTP: engineHTTP{
			baseURL: "http://worker.test", httpClient: &http.Client{Transport: transport},
		}}, protocol.Heartbeat{}, 7)
		task := Task{checkpoints: manager}
		copyOfTask := task
		first, second := make(chan error, 1), make(chan error, 1)
		go func() { first <- task.Checkpoint(t.Context(), CheckpointRequest{State: json.RawMessage("null")}) }()
		<-started
		go func() {
			second <- copyOfTask.Checkpoint(t.Context(), CheckpointRequest{State: json.RawMessage("false")})
		}()
		synctest.Wait()
		if len(attempts) != 1 {
			t.Fatalf("another checkpoint started while the first was outstanding: %d", len(attempts))
		}
		close(release)
		if err := <-first; err != nil {
			t.Fatal(err)
		}
		if err := <-second; err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(attempts[0], attempts[1]) {
			t.Fatal("retry changed the encoded checkpoint operation")
		}
		var a, b protocol.Checkpoint
		if json.Unmarshal(attempts[0], &a) != nil || json.Unmarshal(attempts[2], &b) != nil ||
			*a.ExpectedRevision != 7 || *b.ExpectedRevision != 8 || a.OperationID == b.OperationID {
			t.Fatalf("checkpoint revisions or identities did not advance: %+v, %+v", a, b)
		}
		if revision, known, err := manager.finish(t.Context()); err != nil || !known || revision != 9 {
			t.Fatalf("finished attempt has revision %d, confirmed=%t, drain error=%v", revision, known, err)
		}
		if err := copyOfTask.Checkpoint(t.Context(), CheckpointRequest{State: json.RawMessage("null")}); !errors.Is(err, ErrCheckpointClosed) {
			t.Fatalf("checkpoint after finish: %v", err)
		}
	})
}

func TestUncertainCheckpointPreventsFurtherWritesAndSuspension(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var original []byte
		transport := workerTestTransport(func(request *http.Request) (*http.Response, error) {
			raw, err := io.ReadAll(request.Body)
			if err != nil {
				return nil, err
			}
			if original == nil {
				original = raw
			} else if !bytes.Equal(original, raw) {
				t.Error("reconciliation issued a new checkpoint operation")
			}
			return nil, errors.New("connection unavailable")
		})
		manager := newCheckpointManager(t.Context(), workerAPIClient{engineHTTP: engineHTTP{
			baseURL: "http://worker.test", httpClient: &http.Client{Transport: transport},
		}}, protocol.Heartbeat{}, 0)
		for _, input := range []string{"null", "false"} {
			if err := manager.checkpoint(t.Context(), CheckpointRequest{State: json.RawMessage(input)}); !errors.Is(err, ErrCheckpointUncertain) {
				t.Fatalf("checkpoint %s returned %v", input, err)
			}
		}
		if revision, known, err := manager.finish(t.Context()); err != nil || known || revision != 0 {
			t.Fatalf("expected a drained but unknown revision, got %d, confirmed=%t, drain error=%v", revision, known, err)
		}
	})
}

func checkpointReply(revision int64) *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(strings.NewReader(fmt.Sprintf(`{"checkpoint_revision":%d}`, revision))),
	}
}

func TestHandlerFinishWaitsForActiveCheckpoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started, release := make(chan struct{}), make(chan struct{})
		transport := workerTestTransport(func(_ *http.Request) (*http.Response, error) {
			close(started)
			<-release
			return checkpointReply(1), nil
		})
		manager := newCheckpointManager(t.Context(), workerAPIClient{engineHTTP: engineHTTP{
			baseURL: "http://worker.test", httpClient: &http.Client{Transport: transport},
		}}, protocol.Heartbeat{}, 0)
		written, finished := make(chan error, 1), make(chan int64, 1)
		go func() { written <- manager.checkpoint(t.Context(), CheckpointRequest{State: json.RawMessage("null")}) }()
		<-started
		go func() {
			revision, known, err := manager.finish(t.Context())
			if err != nil || !known {
				t.Errorf("handler completion could not resolve the checkpoint: %v", err)
			}
			finished <- revision
		}()
		synctest.Wait()
		select {
		case <-finished:
			t.Fatal("handler completion raced ahead of the checkpoint")
		default:
		}
		if err := manager.checkpoint(t.Context(), CheckpointRequest{State: json.RawMessage("true")}); !errors.Is(err, ErrCheckpointClosed) {
			t.Errorf("finish accepted a new checkpoint: %v", err)
		}
		close(release)
		if err := <-written; err != nil {
			t.Fatal(err)
		}
		if revision := <-finished; revision != 1 {
			t.Fatalf("finish returned the wrong revision: %d", revision)
		}
	})
}

func TestHandlerOutcomesAfterUnreconciledCheckpoint(t *testing.T) {
	for _, test := range []struct {
		name       string
		result     HandlerResult
		handlerErr error
		errorCode  string
	}{
		{name: "success", result: Success(json.RawMessage(`{"completed":true}`))},
		{name: "retryable failure", handlerErr: errors.New("temporarily unavailable"), errorCode: protocol.RetryableFailure},
		{name: "permanent failure", handlerErr: Permanent(errors.New("invalid configuration")), errorCode: protocol.PermanentFailure},
		{name: "suspension", result: Suspend(Suspension{Checkpoint: json.RawMessage("null"), Request: json.RawMessage("null")})},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				started := time.Now()
				reference := DefinitionReference{Name: "checkpoint-test", Version: 1}
				checkpointAttempts := 0
				var completions []protocol.Completion
				worker := &Worker{
					options: WorkerOptions{
						WorkerID: "test-worker", Handlers: map[DefinitionReference]HandlerRegistration{
							reference: {Handler: func(ctx context.Context, task Task) (HandlerResult, error) {
								err := task.Checkpoint(ctx, CheckpointRequest{State: json.RawMessage("null")})
								if !errors.Is(err, ErrCheckpointUncertain) {
									t.Errorf("checkpoint returned %v, want uncertain revision", err)
								}
								return test.result, test.handlerErr
							}},
						},
					},
					apiClient: workerAPIClient{engineHTTP: engineHTTP{baseURL: "http://worker.test", httpClient: &http.Client{
						Transport: workerTestTransport(func(request *http.Request) (*http.Response, error) {
							switch request.URL.Path {
							case protocol.CheckpointPath:
								checkpointAttempts++
								return nil, errors.New("checkpoint response lost")
							case protocol.CompletePath:
								var completion protocol.Completion
								if err := json.NewDecoder(request.Body).Decode(&completion); err != nil {
									t.Errorf("decode completion: %v", err)
								}
								completions = append(completions, completion)
								return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody}, nil
							default:
								t.Errorf("unexpected request to %s", request.URL.Path)
								return &http.Response{StatusCode: http.StatusConflict, Body: http.NoBody}, nil
							}
						}),
					}}},
				}
				// Both reconciliation windows fit within the execution lease,
				// and the first heartbeat is due only after they elapse.
				worker.apiClient.onAuthenticationRejected = func() { t.Error("unexpected authentication failure") }
				worker.executeAssignment(t.Context(), claimedAssignment{
					wire:              protocol.Assignment{TaskID: "task", AttemptID: "attempt", FencingToken: 4},
					definition:        reference,
					window:            ownershipWindow{leaseUntil: started.Add(time.Minute), deadline: started.Add(time.Minute)},
					heartbeatInterval: 20 * time.Second,
				})
				if checkpointAttempts < 2 || time.Since(started) != 2*checkpointWindow {
					t.Fatalf("checkpoint did not exhaust bounded reconciliation: %d requests, %s", checkpointAttempts, time.Since(started))
				}
				if test.result.Suspension != nil {
					if len(completions) != 0 {
						t.Fatalf("unreconciled suspension sent completion: %+v", completions)
					}
					return
				}
				if len(completions) != 1 {
					t.Fatalf("received %d completions, want one", len(completions))
				}
				completion := completions[0]
				if completion.AttemptID != "attempt" || completion.TaskID != "task" || completion.FencingToken != 4 ||
					completion.ErrorCode != test.errorCode || !bytes.Equal(completion.Result, test.result.Output) {
					t.Fatalf("unexpected fenced completion: %+v", completion)
				}
			})
		})
	}
}
