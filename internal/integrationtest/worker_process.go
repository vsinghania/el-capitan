//go:build integration

package integrationtest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/vsinghania/workflow-engine/worker-sdk/go"
)

type WorkerProcess struct {
	command *exec.Cmd
	marker  string
	stopped bool
}

func StartWorkerProcess(t *testing.T, ctx context.Context, options WorkerProcessOptions) (*WorkerProcess, workflow.Task) {
	t.Helper()
	process := LaunchWorkerProcess(t, ctx, options)
	var assignment workflow.Task
	Await(t, ctx, "child worker handler start", func() bool {
		body, err := os.ReadFile(process.marker)
		if errors.Is(err, os.ErrNotExist) {
			return false
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(body, &assignment); err != nil {
			t.Fatal(err)
		}
		return true
	})
	return process, assignment
}

func LaunchWorkerProcess(t *testing.T, ctx context.Context, options WorkerProcessOptions) *WorkerProcess {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(t.TempDir(), "assignment.json")
	command := exec.CommandContext(ctx, executable, "-test.run=^TestPhaseFourWorkerProcess$")
	command.Env = append(os.Environ(),
		"PHASE4_CHILD_MARKER="+marker, "PHASE4_CHILD_API="+options.Endpoint, "PHASE4_CHILD_TYPE="+options.TaskName,
		"PHASE4_CHILD_API_KEY="+options.APIKey, "PHASE4_CHILD_WORKER="+options.WorkerID, "PHASE4_CHILD_MODE="+options.Mode,
		"TEST_BROKER_URL="+options.BrokerURL,
	)
	command.Stdout, command.Stderr = os.Stdout, os.Stderr
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	process := &WorkerProcess{command: command, marker: marker}
	t.Cleanup(func() { process.Kill(t) })
	return process
}

func (process *WorkerProcess) Kill(t *testing.T) {
	t.Helper()
	if process.stopped {
		return
	}
	process.stopped = true
	if err := process.command.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		t.Errorf("kill worker process: %v", err)
	}
	var exit *exec.ExitError
	if err := process.command.Wait(); err != nil && !errors.As(err, &exit) {
		t.Errorf("wait for worker process: %v", err)
	}
}

func (process *WorkerProcess) PID() int {
	return process.command.Process.Pid
}

func (process *WorkerProcess) MarkerPath() string {
	return process.marker
}

func (process *WorkerProcess) Signal(signal os.Signal) error {
	return process.command.Process.Signal(signal)
}

type WorkerProcessOptions struct {
	Endpoint  string
	APIKey    string
	BrokerURL string
	TaskName  string
	WorkerID  string
	Mode      string
}

// The parent starts this test in a separate OS process with a single public SDK
// handler. The marker is written after durable claim and broker ACK.
func RunWorkerProcess(t *testing.T) {
	marker := os.Getenv("PHASE4_CHILD_MARKER")
	if marker == "" {
		t.Skip("worker process helper")
	}
	mode := os.Getenv("PHASE4_CHILD_MODE")
	var timings *os.File
	if mode == "measure" {
		var err error
		timings, err = os.Create(marker + ".timings")
		if err != nil {
			t.Fatal(err)
		}
		defer timings.Close()
	}
	handler := func(ctx context.Context, assignment workflow.Task) (workflow.HandlerResult, error) {
		if timings != nil {
			if _, err := fmt.Fprintf(timings, "%s %d\n", assignment.AttemptID, time.Now().UnixMicro()); err != nil {
				return workflow.HandlerResult{}, workflow.Permanent(err)
			}
			return workflow.Success(json.RawMessage(`{"sum":6}`)), nil
		}
		data, err := json.Marshal(assignment)
		if err != nil {
			return workflow.HandlerResult{}, workflow.Permanent(err)
		}
		if err := os.WriteFile(marker+".tmp", data, 0600); err != nil {
			return workflow.HandlerResult{}, workflow.Permanent(err)
		}
		if err := os.Rename(marker+".tmp", marker); err != nil {
			return workflow.HandlerResult{}, workflow.Permanent(err)
		}
		switch mode {
		case "retry":
			return workflow.HandlerResult{}, errors.New("retryable test failure")
		case "checkpoint":
			if err := assignment.Checkpoint(ctx, workflow.CheckpointRequest{
				State: json.RawMessage(`{"committed":true}`), ConsumeResumeInput: assignment.PendingResume != nil,
			}); err != nil {
				return workflow.HandlerResult{}, err
			}
			<-ctx.Done()
			return workflow.HandlerResult{}, ctx.Err()
		case "block", "pause":
			<-ctx.Done()
			if mode == "pause" {
				if err := os.WriteFile(marker+".lost", nil, 0600); err != nil {
					return workflow.HandlerResult{}, workflow.Permanent(err)
				}
			}
			return workflow.HandlerResult{}, ctx.Err()
		case "slow":
			timer := time.NewTimer(1800 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-ctx.Done():
				return workflow.HandlerResult{}, ctx.Err()
			}
		}
		return workflow.Success(json.RawMessage(`{"sum":6}`)), nil
	}
	worker, err := workflow.NewWorker(workflow.WorkerOptions{
		ServiceURL: os.Getenv("PHASE4_CHILD_API"), BrokerURL: os.Getenv("TEST_BROKER_URL"),
		WorkerID: os.Getenv("PHASE4_CHILD_WORKER"), APIKey: os.Getenv("PHASE4_CHILD_API_KEY"),
		Handlers: map[workflow.DefinitionReference]workflow.HandlerRegistration{{Name: os.Getenv("PHASE4_CHILD_TYPE"), Version: 1}: {Handler: handler}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
}
