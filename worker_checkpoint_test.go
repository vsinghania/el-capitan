package workflow

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/vsinghania/workflow-engine/internal/workerwire"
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
		manager := newCheckpointManager(t.Context(), workerAPIClient{
			baseURL: "http://worker.test", httpClient: &http.Client{Transport: transport},
		}, workerwire.Heartbeat{}, 7, func() {})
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
		var a, b workerwire.Checkpoint
		if json.Unmarshal(attempts[0], &a) != nil || json.Unmarshal(attempts[2], &b) != nil ||
			*a.ExpectedRevision != 7 || *b.ExpectedRevision != 8 || a.OperationID == b.OperationID {
			t.Fatalf("checkpoint revisions or identities did not advance: %+v, %+v", a, b)
		}
		if revision, known := manager.finish(t.Context()); !known || revision != 9 {
			t.Fatalf("finished attempt has revision %d, confirmed=%t", revision, known)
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
		manager := newCheckpointManager(t.Context(), workerAPIClient{
			baseURL: "http://worker.test", httpClient: &http.Client{Transport: transport},
		}, workerwire.Heartbeat{}, 0, func() {})
		for _, input := range []string{"null", "false"} {
			if err := manager.checkpoint(t.Context(), CheckpointRequest{State: json.RawMessage(input)}); !errors.Is(err, ErrCheckpointUncertain) {
				t.Fatalf("checkpoint %s returned %v", input, err)
			}
		}
		if revision, known := manager.finish(t.Context()); known || revision != 0 {
			t.Fatalf("unknown checkpoint falsely advanced to %d, confirmed=%t", revision, known)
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
		manager := newCheckpointManager(t.Context(), workerAPIClient{
			baseURL: "http://worker.test", httpClient: &http.Client{Transport: transport},
		}, workerwire.Heartbeat{}, 0, func() {})
		written, finished := make(chan error, 1), make(chan int64, 1)
		go func() { written <- manager.checkpoint(t.Context(), CheckpointRequest{State: json.RawMessage("null")}) }()
		<-started
		go func() {
			revision, known := manager.finish(t.Context())
			if !known {
				t.Error("handler completion could not resolve the checkpoint")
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
