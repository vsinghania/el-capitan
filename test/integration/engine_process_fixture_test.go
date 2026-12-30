//go:build integration && reliability

package integration

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/integrationtest"
)

type reliabilityEngineProcess struct {
	command  *exec.Cmd
	endpoint string
	logPath  string
	done     chan struct{}
	waitErr  error
}

func buildReliabilityEngine(t *testing.T) string {
	t.Helper()
	binary := filepath.Join(t.TempDir(), "el-capitan")
	command := exec.CommandContext(t.Context(), "go", "build", "-o", binary, "../../cmd/el-capitan")
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("build engine subprocess: %v\n%s", err, output)
	}
	return binary
}

func startReliabilityEngine(t *testing.T, ctx context.Context, binary, databaseURL, brokerURL string, overrides ...string) *reliabilityEngineProcess {
	t.Helper()
	logPath := filepath.Join(t.TempDir(), "engine.log")
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	command := exec.CommandContext(ctx, binary, "serve")
	// The caller's .env can hold management settings. These tests never provision, and
	// the management timeout would limit the request timeouts that they can choose.
	command.Env = append(os.Environ(), "DATABASE_URL="+databaseURL, "BROKER_URL="+brokerURL,
		"BROKER_MANAGEMENT_URL=",
		"HTTP_ADDRESS=127.0.0.1:0", "HTTP_TLS_CERT_FILE=", "HTTP_TLS_KEY_FILE=",
		"HTTP_REQUEST_TIMEOUT=30s", "HTTP_SHUTDOWN_TIMEOUT=3s", "ORCHESTRATION_POLL_INTERVAL_MS=25")
	command.Env = append(command.Env, overrides...)
	command.Stderr = logFile
	err = command.Start()
	_ = logFile.Close()
	if err != nil {
		t.Fatal(err)
	}
	process := &reliabilityEngineProcess{command: command, logPath: logPath, done: make(chan struct{})}
	go func() {
		process.waitErr = command.Wait()
		close(process.done)
	}()
	t.Cleanup(func() {
		select {
		case <-process.done:
		default:
			_ = command.Process.Kill()
			<-process.done
		}
	})
	integrationtest.Await(t, ctx, "engine listener address", func() bool {
		data, err := os.ReadFile(logPath)
		if err != nil {
			t.Fatal(err)
		}
		scanner := bufio.NewScanner(bytes.NewReader(data))
		for scanner.Scan() {
			var entry struct {
				Message string `json:"msg"`
				Address string `json:"address"`
			}
			if json.Unmarshal(scanner.Bytes(), &entry) == nil && entry.Message == "HTTP server started" {
				process.endpoint = "http://" + entry.Address
				return true
			}
		}
		select {
		case <-process.done:
			t.Fatalf("engine exited during startup: %v\n%s", process.waitErr, data)
		default:
		}
		return false
	})
	return process
}

func (process *reliabilityEngineProcess) stop(t *testing.T, signal syscall.Signal) {
	t.Helper()
	if err := process.command.Process.Signal(signal); err != nil {
		t.Fatal(err)
	}
	select {
	case <-process.done:
		if signal == syscall.SIGTERM && process.waitErr == nil {
			return
		}
		var exit *exec.ExitError
		if signal == syscall.SIGKILL && errors.As(process.waitErr, &exit) {
			if status, ok := exit.Sys().(syscall.WaitStatus); ok && status.Signal() == signal {
				return
			}
		}
		t.Fatalf("engine exit after %s: %v", signal, process.waitErr)
	case <-time.After(5 * time.Second):
		t.Fatalf("engine did not exit after %s", signal)
	}
}
