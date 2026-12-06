package job

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"

	"github.com/vsinghania/workflow-engine/internal/task"
)

const MaxInputBytes = 64 * 1024

// Submission is the atomic creation request for one job, task and dispatch.
// Input contains canonical JSON and must not be mutated during persistence.
type Submission struct {
	JobID         string
	TaskID        string
	DispatchID    string
	Key           string
	Fingerprint   string
	Type          string
	Input         []byte
	Policy        task.Policy
	CorrelationID string
}

func validateSubmissionRequest(request SubmitRequest) error {
	if !printableKey(request.Key) || len(request.CorrelationID) > 128 {
		return ErrInvalidRequest
	}
	for _, character := range request.CorrelationID {
		if character < 0x21 || character > 0x7e {
			return ErrInvalidRequest
		}
	}

	if err := task.ValidateType(request.Type); err != nil {
		return fmt.Errorf("task type: %w", ErrInvalidRequest)
	}
	if len(request.Input) == 0 {
		return ErrInvalidRequest
	}
	if len(request.Input) > MaxInputBytes {
		return ErrPayloadTooLarge
	}

	return nil
}

func printableKey(value string) bool {
	if len(value) == 0 || len(value) > 128 {
		return false
	}
	for _, character := range value {
		if character < 0x21 || character > 0x7e {
			return false
		}
	}
	return true
}

// requestFingerprint excludes submission key, correlation and execution policy.
// The separator is unambiguous because task type names cannot contain NUL.
func requestFingerprint(taskType string, canonicalInput []byte) string {
	hash := sha256.New()
	_, _ = hash.Write([]byte(taskType))
	_, _ = hash.Write([]byte{0})
	_, _ = hash.Write(canonicalInput)
	return hex.EncodeToString(hash.Sum(nil))
}

type ExistingSubmission struct {
	Job         Job
	Fingerprint string
}

type SubmitRequest struct {
	Key           string
	Type          string
	Input         []byte
	CorrelationID string
}
