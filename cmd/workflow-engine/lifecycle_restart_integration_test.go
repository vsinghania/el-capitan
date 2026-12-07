//go:build integration

package main

import (
	"context"
	"crypto/rand"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/vsinghania/workflow-engine/internal/execution"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres"
)

func TestRetrySurvivesIsolatedPostgresServiceAndWorkerRestart(t *testing.T) {
	if os.Getenv("PHASE4_TEST_DATABASE_RESTART") != "1" {
		t.Skip("run make test-phase4-restart to provision an isolated PostgreSQL container")
	}
	databaseOptions, containerID := startRestartTestDatabase(t)
	if err := postgres.Migrate(t.Context(), databaseOptions, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	database, err := postgres.Open(t.Context(), databaseOptions)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })
	brokerURL := os.Getenv("TEST_BROKER_URL")
	definition := integrationDefinition(integrationTaskType())
	definition.Policy.RetryBase = 8 * time.Second
	definition.Policy.RetryCap = 8 * time.Second
	t.Cleanup(func() { removeOwnedQueues(t, brokerURL, definition.Type) })

	// Pause the scheduler by using a long first interval. The retry must
	// remain durable until the restarted service owns its activation.
	options := execution.DefaultLifecycleOptions()
	options.RetryInterval = time.Hour
	before := startLifecycleHTTPFixture(t, database, options, definition, brokerURL)
	success := submitLifecycleJob(t, before, "finished-before-restart", 202)
	fast, _ := startWorkerProcess(t, before, "before-worker", "fast")
	before.awaitJobStatus(t, success.ID, "succeeded")
	fast.kill(t)

	accepted := submitLifecycleJob(t, before, "retry-across-restart", 202)
	failing, _ := startWorkerProcess(t, before, "before-retry-worker", "retry")
	waiting := before.awaitJobStatus(t, accepted.ID, "retry_wait")
	if waiting.NextEligibleAt == nil || waiting.AttemptCount != 1 {
		t.Fatalf("retry state before restart: %+v", waiting)
	}
	failing.kill(t)
	before.stop()
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}

	dockerRestartCommand(t, t.Context(), "restart", "--time", "5", containerID)
	// Docker may choose a fresh host port for a dynamic publication.
	connectionURL, err := url.Parse(databaseOptions.URL)
	if err != nil {
		t.Fatal("invalid generated database URL")
	}
	connectionURL.Host = dockerRestartCommand(t, t.Context(), "port", containerID, "5432/tcp")
	databaseOptions.URL = connectionURL.String()
	awaitRestartTestDatabase(t, databaseOptions)
	reopened, err := postgres.Open(t.Context(), databaseOptions)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })

	var persisted time.Time
	if err := reopened.ORM().Raw("SELECT next_eligible_at FROM tasks WHERE id = ?", accepted.TaskID).Row().Scan(&persisted); err != nil ||
		!persisted.Equal(*waiting.NextEligibleAt) {
		t.Fatalf("retry time did not survive PostgreSQL restart: %v, %v", persisted, err)
	}

	options.RetryInterval = 20 * time.Millisecond
	after := startLifecycleHTTPFixture(t, reopened, options, definition, brokerURL)
	_, assignment := startWorkerProcess(t, after, "after-worker", "fast")
	finished := after.awaitJobStatus(t, accepted.ID, "succeeded")
	history := after.readHistory(t, accepted.ID)
	terminal := after.awaitJobStatus(t, success.ID, "succeeded")
	if assignment.JobID != accepted.ID || finished.AttemptCount != 2 || len(history) != 2 ||
		history[0].ErrorCode != execution.RetryableFailure || history[1].Number != 2 ||
		history[1].StartedAt.Before(persisted) || terminal.AttemptCount != 1 ||
		len(after.readHistory(t, success.ID)) != 1 {
		t.Fatalf("incorrect state after retained-data restart: job=%+v attempts=%+v original=%+v", finished, history, terminal)
	}
}

func startRestartTestDatabase(t *testing.T) (postgres.Options, string) {
	t.Helper()
	password := rand.Text()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	containerID := dockerRestartCommand(t, ctx, "run", "--detach",
		"--publish", "127.0.0.1::5432",
		"--env", "POSTGRES_PASSWORD="+password,
		"--env", "POSTGRES_USER=workflow",
		"--env", "POSTGRES_DB=workflow",
		"postgres:18.7",
	)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		dockerRestartCommand(t, ctx, "rm", "-f", "-v", containerID)
	})
	address := dockerRestartCommand(t, ctx, "port", containerID, "5432/tcp")
	databaseURL := (&url.URL{
		Scheme: "postgres", Host: address, User: url.UserPassword("workflow", password),
		Path: "/workflow", RawQuery: "sslmode=disable",
	}).String()
	options := postgres.Options{URL: databaseURL, ConnectTimeout: time.Second, MaxOpenConns: 8, MaxIdleConns: 2}
	awaitRestartTestDatabase(t, options)
	return options, containerID
}

func awaitRestartTestDatabase(t *testing.T, options postgres.Options) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	awaitWorkerCondition(t, ctx, "isolated PostgreSQL to start", func() bool {
		database, err := postgres.Open(ctx, options)
		if err != nil {
			return false
		}
		_ = database.Close()
		return true
	})
}

func dockerRestartCommand(t *testing.T, ctx context.Context, arguments ...string) string {
	t.Helper()
	output, err := exec.CommandContext(ctx, "docker", arguments...).Output()
	if err != nil {
		t.Fatalf("isolated PostgreSQL docker %s failed: %v", arguments[0], err)
	}
	return strings.TrimSpace(string(output))
}
