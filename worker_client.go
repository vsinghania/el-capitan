package workflow

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	"github.com/vsinghania/workflow-engine/internal/workerwire"
)

type workerClient struct {
	baseURL string
	http    *http.Client
}

func newWorkerClient(baseURL string) workerClient {
	return workerClient{
		baseURL: baseURL,
		http: &http.Client{
			Timeout:       5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

func (client workerClient) register(ctx context.Context, registration workerwire.Registration) error {
	status, err := client.post(ctx, workerwire.RegisterPath, registration, nil)
	if err != nil {
		return err
	}
	if status != http.StatusNoContent {
		return fmt.Errorf("worker registration returned HTTP %d", status)
	}
	return nil
}

func (client workerClient) claim(ctx context.Context, claim workerwire.Claim) (*workerwire.Assignment, bool, error) {
	var assignment workerwire.Assignment
	status, err := client.post(ctx, workerwire.ClaimPath, claim, func(raw []byte) error {
		if err := json.Unmarshal(raw, &assignment); err != nil {
			return err
		}
		if assignment.TaskID != claim.TaskID || assignment.Type != claim.Type ||
			!identity.ValidDurableIdentifier(assignment.AttemptID) || !identity.ValidDurableIdentifier(assignment.JobID) ||
			assignment.FencingToken < 1 || assignment.DeadlineAt.IsZero() || len(assignment.Input) == 0 {
			return errors.New("invalid worker assignment")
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

func (client workerClient) post(ctx context.Context, path string, payload any, decode func([]byte) error) (int, error) {
	var raw bytes.Buffer
	encoder := json.NewEncoder(&raw)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(payload); err != nil {
		return 0, errors.New("worker request could not be encoded")
	}
	delay := 200 * time.Millisecond
	for ctx.Err() == nil {
		status, retry := client.send(ctx, path, raw.Bytes(), decode)
		if !retry {
			return status, nil
		}
		pause(ctx, delay)
		delay = min(2*time.Second, delay*2)
	}
	return 0, ctx.Err()
}

func (client workerClient) send(ctx context.Context, path string, raw []byte, decode func([]byte) error) (int, bool) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, client.baseURL+path, bytes.NewReader(raw))
	if err != nil {
		return 0, false
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := client.http.Do(request)
	if err != nil {
		return 0, true
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, 1024*1024+1))
	if err != nil || response.StatusCode == http.StatusTooManyRequests || response.StatusCode >= 500 {
		return response.StatusCode, true
	}
	if response.StatusCode == http.StatusOK && decode != nil {
		if len(body) > 1024*1024 || decode(body) != nil {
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
