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

	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	"github.com/vsinghania/workflow-engine/internal/workerwire"
)

type workerAPIClient struct {
	baseURL    string
	httpClient *http.Client
}

func newWorkerAPIClient(baseURL string) workerAPIClient {
	return workerAPIClient{
		baseURL: baseURL,
		httpClient: &http.Client{
			Timeout:       5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

func (client workerAPIClient) registerWorker(ctx context.Context, registration workerwire.Registration) error {
	status, err := client.postWithRetry(ctx, workerwire.RegisterPath, registration, nil)
	if err != nil {
		return err
	}
	if status != http.StatusNoContent {
		return fmt.Errorf("worker registration returned HTTP %d", status)
	}
	return nil
}

func (client workerAPIClient) claimDispatch(ctx context.Context, claimRequest workerwire.Claim) (*claimedAssignment, bool, error) {
	var assignment claimedAssignment
	status, err := client.postWithRetry(ctx, workerwire.ClaimPath, claimRequest, func(responseBody []byte, sentAt time.Time) error {
		var wire workerwire.Assignment
		if err := json.Unmarshal(responseBody, &wire); err != nil {
			return err
		}
		if wire.TaskID != claimRequest.TaskID || wire.Type != claimRequest.Type ||
			!identity.ValidDurableIdentifier(wire.AttemptID) || !identity.ValidDurableIdentifier(wire.JobID) ||
			wire.FencingToken < 1 || len(wire.Input) == 0 ||
			wire.HeartbeatIntervalMS < 1 || wire.HeartbeatIntervalMS > time.Hour.Milliseconds() {
			return errors.New("invalid worker assignment")
		}
		window, err := localOwnershipWindow(wire.LeaseTiming, sentAt)
		if err != nil {
			return err
		}
		assignment = claimedAssignment{
			wire: wire, window: window, heartbeatInterval: time.Duration(wire.HeartbeatIntervalMS) * time.Millisecond,
		}
		return nil
	})
	if err != nil || status == http.StatusNoContent {
		return nil, false, err
	}
	if status != http.StatusOK {
		return nil, status == http.StatusBadRequest, fmt.Errorf("worker claim returned HTTP %d", status)
	}
	return &assignment, false, nil
}

func (client workerAPIClient) renewLease(ctx context.Context, heartbeat workerwire.Heartbeat) (ownershipWindow, error) {
	var window ownershipWindow
	status, err := client.postWithRetry(ctx, workerwire.HeartbeatPath, heartbeat, func(body []byte, sentAt time.Time) error {
		var timing workerwire.LeaseTiming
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
	sentAt := time.Now()
	response, err := client.httpClient.Do(request)
	if err != nil {
		return 0, true
	}
	defer response.Body.Close()
	responseBody, err := io.ReadAll(io.LimitReader(response.Body, 1024*1024+1))
	if err != nil || response.StatusCode == http.StatusTooManyRequests || response.StatusCode >= 500 {
		return response.StatusCode, true
	}
	if response.StatusCode == http.StatusOK && decodeResponse != nil {
		if len(responseBody) > 1024*1024 || decodeResponse(responseBody, sentAt) != nil {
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
