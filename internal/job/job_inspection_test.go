package job_test

import (
	"context"
	"errors"
	"github.com/vsinghania/workflow-engine/internal/job"
	"testing"
)

func TestServiceInspectionValidatesBeforeReading(t *testing.T) {
	calls := 0
	expected := job.Job{ID: "accepted_job"}
	repository := repositoryStub{
		get: func(_ context.Context, id string) (job.Job, error) {
			calls++
			if id != expected.ID {
				t.Fatal("inspection changed the requested identifier")
			}
			return expected, nil
		},
	}
	service, err := serviceFor(repository, inputValidatorFunc(func(context.Context, string, []byte) error {
		return nil
	}), brokerState(false), options())
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"", "invalid/id", "invalid id"} {
		if _, err := service.GetJob(t.Context(), id); !errors.Is(err, job.ErrInvalidRequest) {
			t.Fatalf("invalid identifier %q was accepted: %v", id, err)
		}
	}
	if calls != 0 {
		t.Fatal("invalid inspection reached persistence")
	}
	found, err := service.GetJob(t.Context(), expected.ID)
	if err != nil || found != expected || calls != 1 {
		t.Fatalf("inspection did not return the stored view: %v", err)
	}
}
