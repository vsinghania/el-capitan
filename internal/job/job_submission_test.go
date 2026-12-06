package job_test

import (
	"context"
	"errors"
	"testing"

	"github.com/vsinghania/workflow-engine/internal/job"
	"github.com/vsinghania/workflow-engine/internal/platform/jsondocument"
	"github.com/vsinghania/workflow-engine/internal/task"
)

type repositoryStub struct {
	find   func(context.Context, string) (job.ExistingSubmission, bool, error)
	accept func(context.Context, job.Submission) (job.Job, bool, error)
	get    func(context.Context, string) (job.Job, error)
}

func (repository repositoryStub) FindSubmission(
	ctx context.Context,
	key string,
) (job.ExistingSubmission, bool, error) {
	return repository.find(ctx, key)
}

func (repository repositoryStub) Accept(ctx context.Context, submission job.Submission) (job.Job, bool, error) {
	return repository.accept(ctx, submission)
}

func (repository repositoryStub) GetJob(ctx context.Context, id string) (job.Job, error) {
	if repository.get == nil {
		return job.Job{}, errors.New("unexpected job lookup")
	}
	return repository.get(ctx, id)
}

type inputValidatorFunc func(context.Context, string, []byte) error

func (validator inputValidatorFunc) ValidateInput(ctx context.Context, name string, raw []byte) error {
	return validator(ctx, name, raw)
}

type brokerState bool

func (broker brokerState) Ready() bool {
	return bool(broker)
}

type observer struct{}

func (observer) Accepted(context.Context, job.Job, bool) {}

func options() job.Options {
	return job.Options{
		Definitions: []task.Definition{{
			Type:         "demo.test.v1",
			InputSchema:  []byte("true"),
			OutputSchema: []byte("true"),
			Policy:       task.DefaultPolicy(),
		}},
		PolicyLimits: task.DefaultPolicyLimits(),
	}
}

func serviceFor(
	repository repositoryStub,
	inputValidator job.ITaskInputValidator,
	broker job.IBrokerAvailability,
	options job.Options,
) (job.IService, error) {
	return job.NewService(job.Dependencies{
		SubmissionRepository: repository,
		InspectionRepository: repository,
		InputValidator:       inputValidator,
		Broker:               broker,
		AcceptanceObserver:   observer{},
		CanonicalizeInput:    jsondocument.Canonicalize,
		NewDurableID: func() string {
			return "generated_id"
		},
	}, options)
}

func TestDuplicateDoesNotRequireCurrentCatalogOrBroker(t *testing.T) {
	existing := job.Job{ID: "original_id", Policy: task.DefaultPolicy(), CorrelationID: "original_trace"}
	repository := repositoryStub{
		find: func(context.Context, string) (job.ExistingSubmission, bool, error) {
			return job.ExistingSubmission{
				Job:         existing,
				Fingerprint: "2833a429067c5c897a8731acce990b575d871f36502e6e73590354de1d36b924",
			}, true, nil
		},
		accept: func(context.Context, job.Submission) (job.Job, bool, error) {
			t.Fatal("duplicate reached acceptance")
			return job.Job{}, false, nil
		},
	}
	validator := inputValidatorFunc(func(context.Context, string, []byte) error {
		t.Fatal("duplicate reached schema validation")
		return nil
	})
	submitter, err := serviceFor(repository, validator, brokerState(false), options())
	if err != nil {
		t.Fatal(err)
	}
	accepted, created, err := submitter.Submit(t.Context(), job.SubmitRequest{
		Key:           "same_key",
		Type:          "removed.type.v1",
		Input:         []byte(`{ "b": 2, "a": 1 }`),
		CorrelationID: "new_trace",
	})
	if err != nil || created || accepted != existing {
		t.Fatalf("duplicate changed original acceptance: created=%t, error=%v", created, err)
	}
}

func TestAdmissionRejectsWithoutWriting(t *testing.T) {
	repository := repositoryStub{
		find: func(context.Context, string) (job.ExistingSubmission, bool, error) {
			return job.ExistingSubmission{}, false, nil
		},
		accept: func(context.Context, job.Submission) (job.Job, bool, error) {
			t.Fatal("rejected submission reached persistence")
			return job.Job{}, false, nil
		},
	}
	validator := inputValidatorFunc(func(context.Context, string, []byte) error { return nil })
	submitter, err := serviceFor(repository, validator, brokerState(false), options())
	if err != nil {
		t.Fatal(err)
	}
	request := job.SubmitRequest{Key: "new_key", Type: "demo.test.v1", Input: []byte(`{"a":1}`)}
	if _, _, err := submitter.Submit(t.Context(), request); !errors.Is(err, job.ErrBrokerUnavailable) {
		t.Fatalf("broker outage was not rejected: %v", err)
	}

	request.Input = []byte(`{"a":1,"a":2}`)
	if _, _, err := submitter.Submit(t.Context(), request); !errors.Is(err, job.ErrInvalidRequest) {
		t.Fatalf("duplicate JSON keys accepted: %v", err)
	}
	request.Key = ""
	if _, _, err := submitter.Submit(t.Context(), request); !errors.Is(err, job.ErrInvalidRequest) {
		t.Fatalf("missing submission key accepted: %v", err)
	}
}

func TestAcceptanceUsesCanonicalInputAndPolicySnapshot(t *testing.T) {
	configuration := options()
	expectedPolicy := configuration.Definitions[0].Policy
	repositoryError := errors.New("database failure")
	repository := repositoryStub{
		find: func(context.Context, string) (job.ExistingSubmission, bool, error) {
			return job.ExistingSubmission{}, false, nil
		},
		accept: func(_ context.Context, submission job.Submission) (job.Job, bool, error) {
			if submission.Policy != expectedPolicy || string(submission.Input) != `{"a":1,"z":2}` {
				t.Fatal("policy or canonical input was changed")
			}
			return job.Job{}, false, repositoryError
		},
	}
	validator := inputValidatorFunc(func(context.Context, string, []byte) error { return nil })
	submitter, err := serviceFor(repository, validator, brokerState(true), configuration)
	if err != nil {
		t.Fatal(err)
	}
	// Mutating caller-owned configuration cannot change the active policy map.
	configuration.Definitions[0].Policy.MaxAttempts = 1
	_, _, err = submitter.Submit(t.Context(), job.SubmitRequest{
		Key:   "new_key",
		Type:  "demo.test.v1",
		Input: []byte(`{ "z": 2, "a": 1 }`),
	})
	if !errors.Is(err, repositoryError) {
		t.Fatalf("persistence error identity lost: %v", err)
	}
}
