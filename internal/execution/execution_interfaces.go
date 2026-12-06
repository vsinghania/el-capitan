package execution

import "context"

type IService interface {
	Register(context.Context, Registration) error
	Claim(context.Context, Claim) (*Assignment, error)
	Complete(context.Context, Completion) error
	ListAttempts(context.Context, string) ([]Attempt, error)
}

// IExecutionRepository serializes ownership changes on the named task.
// A nil assignment denotes an obsolete dispatch. Claim and Resolve replay
// committed requests and check deadlines using the authoritative store's clock.
type IExecutionRepository interface {
	RegisteredTypes(context.Context, []string) (int, error)
	Claim(context.Context, Claim, string) (*Assignment, error)
	OutputSchema(context.Context, string) ([]byte, error)
	Resolve(context.Context, Completion, string) error
	ListAttempts(context.Context, string) ([]Attempt, error)
}

// IResultValidator validates and canonicalizes a JSON result with the stored schema.
type IResultValidator interface {
	ValidateResult(context.Context, []byte, []byte) ([]byte, error)
}
