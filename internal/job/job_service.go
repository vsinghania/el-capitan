// Package job owns durable submission, deduplication and inspection.
package job

import (
	"context"
	"errors"
	"fmt"

	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	"github.com/vsinghania/workflow-engine/internal/task"
)

// Dependencies describes the boundaries used by job operations. The caller owns
// their lifetimes; the service neither opens nor closes infrastructure resources.
type Dependencies struct {
	SubmissionRepository ISubmissionRepository
	InspectionRepository IInspectionRepository
	InputValidator       ITaskInputValidator
	Broker               IBrokerAvailability
	AcceptanceObserver   IJobAcceptanceObserver
	CanonicalizeInput    func([]byte) ([]byte, error)
	NewDurableID         func() string
}

type Options struct {
	Definitions  []task.Definition
	PolicyLimits task.PolicyLimits
}

// jobService is the job capability's entry point for submission and inspection.
// Its immutable acceptance policies are captured at construction.
type jobService struct {
	submissionRepository ISubmissionRepository
	inspectionRepository IInspectionRepository
	inputValidator       ITaskInputValidator
	broker               IBrokerAvailability
	acceptanceObserver   IJobAcceptanceObserver
	canonicalizeInput    func([]byte) ([]byte, error)
	newDurableID         func() string
	policies             map[string]task.Policy
}

func NewService(dependencies Dependencies, options Options) (IService, error) {
	if err := validateDependencies(dependencies); err != nil {
		return nil, err
	}
	policies, err := admissionPolicies(options)
	if err != nil {
		return nil, err
	}
	return &jobService{
		submissionRepository: dependencies.SubmissionRepository,
		inspectionRepository: dependencies.InspectionRepository,
		inputValidator:       dependencies.InputValidator,
		broker:               dependencies.Broker,
		acceptanceObserver:   dependencies.AcceptanceObserver,
		canonicalizeInput:    dependencies.CanonicalizeInput,
		newDurableID:         dependencies.NewDurableID,
		policies:             policies,
	}, nil
}

func validateDependencies(dependencies Dependencies) error {
	if dependencies.SubmissionRepository == nil || dependencies.InspectionRepository == nil {
		return errors.New("job service requires submission and inspection repositories")
	}
	if dependencies.InputValidator == nil || dependencies.Broker == nil || dependencies.AcceptanceObserver == nil {
		return errors.New("job service requires validation, broker and observer dependencies")
	}
	if dependencies.CanonicalizeInput == nil || dependencies.NewDurableID == nil {
		return errors.New("job service requires canonicalization and ID generation")
	}
	return nil
}

func admissionPolicies(options Options) (map[string]task.Policy, error) {
	policies := make(map[string]task.Policy, len(options.Definitions))
	for _, definition := range options.Definitions {
		if err := definition.Validate(options.PolicyLimits); err != nil {
			return nil, err
		}
		if _, exists := policies[definition.Type]; exists {
			return nil, errors.New("admission catalog contains duplicate task types")
		}
		policies[definition.Type] = definition.Policy
	}
	return policies, nil
}

// GetJob validates the identifier and returns the durable inspection view.
func (service *jobService) GetJob(ctx context.Context, jobID string) (Job, error) {
	if !identity.ValidDurableIdentifier(jobID) {
		return Job{}, ErrInvalidRequest
	}
	return service.inspectionRepository.GetJob(ctx, jobID)
}

// Submit resolves existing keys before current catalog or broker checks. A
// successful new admission commits the job, task and initial dispatch atomically.
// An interrupted response can follow a commit; callers must retry the same key.
func (service *jobService) Submit(ctx context.Context, submitRequest SubmitRequest) (Job, bool, error) {
	canonicalInput, err := service.canonicalSubmissionInput(ctx, submitRequest)
	if err != nil {
		return Job{}, false, err
	}
	submissionFingerprint := requestFingerprint(submitRequest.Type, canonicalInput)
	existingJob, submissionFound, err := service.findMatchingSubmission(ctx, submitRequest.Key, submissionFingerprint)
	if err != nil {
		return Job{}, false, err
	}
	if submissionFound {
		service.acceptanceObserver.Accepted(ctx, existingJob, false)
		return existingJob, false, nil
	}
	submission, err := service.prepareSubmission(ctx, submitRequest, canonicalInput, submissionFingerprint)
	if err != nil {
		return Job{}, false, err
	}
	acceptedJob, jobCreated, err := service.submissionRepository.Accept(ctx, submission)
	if err != nil {
		return Job{}, false, fmt.Errorf("accept submission: %w", err)
	}
	service.acceptanceObserver.Accepted(ctx, acceptedJob, jobCreated)
	return acceptedJob, jobCreated, nil
}

func (service *jobService) canonicalSubmissionInput(ctx context.Context, request SubmitRequest) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateSubmissionRequest(request); err != nil {
		return nil, err
	}
	canonicalInput, err := service.canonicalizeInput(request.Input)
	if err != nil {
		return nil, ErrInvalidRequest
	}
	if len(canonicalInput) > MaxInputBytes {
		return nil, ErrPayloadTooLarge
	}
	return canonicalInput, nil
}

func (service *jobService) findMatchingSubmission(ctx context.Context, key, fingerprint string) (Job, bool, error) {
	existing, found, err := service.submissionRepository.FindSubmission(ctx, key)
	if err != nil {
		return Job{}, false, fmt.Errorf("find submission: %w", err)
	}
	if found && existing.Fingerprint != fingerprint {
		return Job{}, false, ErrSubmissionConflict
	}
	return existing.Job, found, nil
}

func (service *jobService) prepareSubmission(
	ctx context.Context,
	request SubmitRequest,
	canonicalInput []byte,
	fingerprint string,
) (Submission, error) {
	policy, err := service.checkAdmission(ctx, request.Type, canonicalInput)
	if err != nil {
		return Submission{}, err
	}
	correlationID := request.CorrelationID
	if correlationID == "" {
		correlationID = service.newDurableID()
	}
	submission := Submission{
		JobID:         service.newDurableID(),
		TaskID:        service.newDurableID(),
		DispatchID:    service.newDurableID(),
		Key:           request.Key,
		Fingerprint:   fingerprint,
		Type:          request.Type,
		Input:         canonicalInput,
		Policy:        policy,
		CorrelationID: correlationID,
	}
	if !identity.ValidDurableIdentifier(submission.JobID) ||
		!identity.ValidDurableIdentifier(submission.TaskID) ||
		!identity.ValidDurableIdentifier(submission.DispatchID) {
		return Submission{}, errors.New("ID generator returned an invalid identifier")
	}
	return submission, nil
}

func (service *jobService) checkAdmission(ctx context.Context, taskType string, input []byte) (task.Policy, error) {
	policy, registered := service.policies[taskType]
	if !registered {
		return task.Policy{}, ErrInvalidRequest
	}
	if err := service.inputValidator.ValidateInput(ctx, taskType, input); err != nil {
		return task.Policy{}, err
	}
	if !service.broker.Ready() {
		return task.Policy{}, ErrBrokerUnavailable
	}
	return policy, nil
}
