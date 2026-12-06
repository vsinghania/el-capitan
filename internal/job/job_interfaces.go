package job

import "context"

// IService is the job service contract for submission and inspection.
// Submit returns created=false when it resolves to an existing job.
type IService interface {
	Submit(context.Context, SubmitRequest) (Job, bool, error)
	GetJob(context.Context, string) (Job, error)
}

// ISubmissionRepository finds optional submissions and atomically accepts work.
// Accept must resolve uniqueness races, compare fingerprints and commit the job,
// task and initial outbox record together. It returns created=false on replay.
type ISubmissionRepository interface {
	FindSubmission(context.Context, string) (ExistingSubmission, bool, error)
	Accept(context.Context, Submission) (Job, bool, error)
}

// IInspectionRepository returns a required job view from one consistent
// persistence snapshot.
type IInspectionRepository interface {
	GetJob(context.Context, string) (Job, error)
}

// ITaskInputValidator validates a job's input for its registered task type.
type ITaskInputValidator interface {
	ValidateInput(context.Context, string, []byte) error
}

// IBrokerAvailability reports whether the broker is ready to accept work.
type IBrokerAvailability interface {
	Ready() bool
}

// IJobAcceptanceObserver records whether submission created or reused a job.
type IJobAcceptanceObserver interface {
	Accepted(context.Context, Job, bool)
}
