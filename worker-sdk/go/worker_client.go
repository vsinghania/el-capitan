package workflow

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"time"

	"github.com/vsinghania/workflow-engine/worker-sdk/go/internal/identity"
	"github.com/vsinghania/workflow-engine/worker-sdk/go/internal/protocol"
)

// ErrWorkerAuthentication indicates that the engine rejected the worker API key.
var ErrWorkerAuthentication = errors.New("worker API key rejected (HTTP 401)")

type workerAPIClient struct {
	baseURL    string
	apiKey     string
	httpClient *http.Client
}

func (client workerAPIClient) registerWorker(ctx context.Context, registration protocol.Registration) (protocol.RegistrationResult, error) {
	var result protocol.RegistrationResult
	status, err := client.postWithRetry(ctx, protocol.RegisterPath, registration, func(response []byte, _ time.Time) error {
		return json.Unmarshal(response, &result)
	})
	if err != nil {
		return result, err
	}
	if status != http.StatusOK {
		return result, fmt.Errorf("worker registration returned HTTP %d", status)
	}
	return result, nil
}

func (client workerAPIClient) claimDispatch(ctx context.Context, claimRequest protocol.Claim) (*claimedAssignment, bool, error) {
	var assignment claimedAssignment
	status, err := client.postWithRetry(ctx, protocol.ClaimPath, claimRequest, func(responseBody []byte, sentAt time.Time) error {
		var err error
		assignment, err = decodeClaimAssignment(responseBody, sentAt, claimRequest)
		return err
	})
	if err != nil || status == http.StatusNoContent {
		return nil, false, err
	}
	if status != http.StatusOK {
		return nil, status == http.StatusBadRequest, fmt.Errorf("worker claim returned HTTP %d", status)
	}
	return &assignment, false, nil
}

func decodeClaimAssignment(body []byte, sentAt time.Time, claimRequest protocol.Claim) (claimedAssignment, error) {
	var wire protocol.Assignment
	if err := json.Unmarshal(body, &wire); err != nil {
		return claimedAssignment{}, err
	}
	if !validClaimAssignment(wire, claimRequest) {
		return claimedAssignment{}, errors.New("invalid worker assignment")
	}
	window, err := localOwnershipWindow(wire.LeaseTiming, sentAt)
	if err != nil {
		return claimedAssignment{}, err
	}
	return claimedAssignment{
		wire:              wire,
		window:            window,
		heartbeatInterval: time.Duration(wire.HeartbeatIntervalMS) * time.Millisecond,
	}, nil
}

func validClaimAssignment(assignment protocol.Assignment, claimRequest protocol.Claim) bool {
	return assignment.TaskID == claimRequest.TaskID &&
		assignment.DefinitionVersionID == claimRequest.DefinitionVersionID &&
		identity.ValidDurableIdentifier(assignment.AttemptID) &&
		assignment.FencingToken > 0 &&
		len(assignment.Input) > 0 &&
		validCheckpointAssignment(assignment) &&
		assignment.HeartbeatIntervalMS >= 1 &&
		assignment.HeartbeatIntervalMS <= time.Hour.Milliseconds()
}

func (client workerAPIClient) renewLease(ctx context.Context, heartbeat protocol.Heartbeat) (ownershipWindow, error) {
	var window ownershipWindow
	status, err := client.postWithRetry(ctx, protocol.HeartbeatPath, heartbeat, func(body []byte, sentAt time.Time) error {
		var timing protocol.LeaseTiming
		if err := json.Unmarshal(body, &timing); err != nil {
			return err
		}
		var err error
		window, err = localOwnershipWindow(timing, sentAt)
		return err
	})
	if err != nil {
		return ownershipWindow{}, err
	}
	if status != http.StatusOK {
		return ownershipWindow{}, fmt.Errorf("worker heartbeat returned HTTP %d", status)
	}
	return window, nil
}

func (client workerAPIClient) postWithRetry(ctx context.Context, path string, requestPayload any, decodeResponse func([]byte, time.Time) error) (int, error) {
	var requestBody bytes.Buffer
	encoder := json.NewEncoder(&requestBody)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(requestPayload); err != nil {
		return 0, errors.New("worker request could not be encoded")
	}
	retryDelay := 200 * time.Millisecond
	for ctx.Err() == nil {
		status, retry := client.sendRequest(ctx, path, requestBody.Bytes(), decodeResponse)
		if status == http.StatusUnauthorized {
			return status, ErrWorkerAuthentication
		}
		if !retry {
			return status, nil
		}
		pause(ctx, retryDelay/2+rand.N(retryDelay/2))
		retryDelay = min(2*time.Second, retryDelay*2)
	}
	return 0, ctx.Err()
}

func (client workerAPIClient) sendRequest(ctx context.Context, path string, requestBody []byte, decodeResponse func([]byte, time.Time) error) (int, bool) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, client.baseURL+path, bytes.NewReader(requestBody))
	if err != nil {
		return 0, false
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Authorization", "Bearer "+client.apiKey)
	sentAt := time.Now()
	response, err := client.httpClient.Do(request)
	if err != nil {
		return 0, true
	}
	defer response.Body.Close()
	// The status is conclusive even if a proxy sends a broken or stalled body.
	if response.StatusCode == http.StatusUnauthorized {
		return response.StatusCode, false
	}
	limit := int64(96 << 10)
	if path == protocol.ClaimPath {
		limit = protocol.AssignmentResponseLimit
	}
	responseBody, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if err != nil || response.StatusCode == http.StatusTooManyRequests || response.StatusCode >= 500 {
		return response.StatusCode, true
	}
	if response.StatusCode == http.StatusOK && decodeResponse != nil {
		if int64(len(responseBody)) > limit || decodeResponse(responseBody, sentAt) != nil {
			return response.StatusCode, true
		}
	}
	return response.StatusCode, false
}

func pause(ctx context.Context, duration time.Duration) {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

func validCheckpointAssignment(assignment protocol.Assignment) bool {
	if assignment.CheckpointRevision < 0 || (assignment.CheckpointRevision > 0) != (len(assignment.Checkpoint) > 0) ||
		assignment.FailureCount < 0 || assignment.SuspensionCount < 0 || assignment.SuspensionCount > assignment.MaxSuspensions ||
		assignment.MaxSuspensions > 100 || assignment.FailureCount >= assignment.MaxAttempts || assignment.MaxAttempts < 1 || assignment.MaxAttempts > 100 {
		return false
	}
	return assignment.PendingResume == nil ||
		(identity.ValidDurableIdentifier(assignment.PendingResume.SuspensionID) && len(assignment.PendingResume.Input) > 0)
}
