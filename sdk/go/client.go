package elcapitan

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/vsinghania/el-capitan/sdk/go/internal/identity"
	"github.com/vsinghania/el-capitan/sdk/go/internal/protocol"
)

const (
	taskDefinitionsPath          = "/v1/task-definitions"
	workflowDefinitionsPath      = "/v1/workflow-definitions"
	currentTenantPath            = "/v1/tenants/me"
	brokerCredentialsPath        = "/v1/tenants/me/broker-credentials"
	defaultResponseLimit         = 1 << 20
	workflowVersionResponseLimit = defaultResponseLimit + 256<<10
)

// Client manages definitions and executions through the engine's HTTP API.
type Client struct {
	engineHTTP
	retry clientRetryPolicy
}

type ClientOptions struct {
	Endpoint string
	APIKey   string
	// InsecureHTTPOrigin is the one origin outside loopback, such as
	// http://engine:8080, that may receive the API key over plain HTTP. For a
	// private network on one machine only. When it is empty, every endpoint
	// outside loopback requires HTTPS.
	InsecureHTTPOrigin string
	// Retry uses the defaults when nil. Set MaxRetries to zero to disable SDK retries.
	Retry *RetryOptions
	// AttemptTimeout and OperationTimeout use the defaults when zero.
	AttemptTimeout   time.Duration
	OperationTimeout time.Duration
}

func NewClient(options ClientOptions) (*Client, error) {
	transport, err := newEngineHTTP(engineConnection{
		endpoint:           options.Endpoint,
		apiKey:             options.APIKey,
		insecureHTTPOrigin: options.InsecureHTTPOrigin,
	})
	if err != nil {
		return nil, err
	}
	retry, err := newClientRetryPolicy(options)
	if err != nil {
		return nil, err
	}
	transport.httpClient.Timeout = retry.attemptTimeout
	return &Client{engineHTTP: transport, retry: retry}, nil
}

// GetCurrentTenant identifies the tenant that owns the client's API key. A
// suspended tenant can still call it.
func (client *Client) GetCurrentTenant(ctx context.Context) (CurrentTenant, error) {
	var current CurrentTenant
	err := client.get(ctx, currentTenantPath, nil, &current, defaultResponseLimit)
	return current, err
}

// GetBrokerCredentials reads the tenant's current RabbitMQ credentials without
// changing them. The API key needs can_read_broker_credentials. Read them again
// after a rotation.
func (client *Client) GetBrokerCredentials(ctx context.Context) (TenantBrokerCredentials, error) {
	var credentials TenantBrokerCredentials
	err := client.get(ctx, brokerCredentialsPath, nil, &credentials, defaultResponseLimit)
	return credentials, err
}

// RegisterTaskDefinition returns created=false when the engine replays a key.
// Retry an uncertain outcome with the same request and IdempotencyKey.
func (client *Client) RegisterTaskDefinition(ctx context.Context, request RegisterTaskDefinitionRequest) (TaskDefinitionVersionSummary, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, client.retry.operationTimeout)
	defer cancel()

	var version TaskDefinitionVersionSummary
	body, err := json.Marshal(request)
	if err != nil {
		return TaskDefinitionVersionSummary{}, false, fmt.Errorf("encode task definition registration: %w", err)
	}
	httpRequest, err := client.newMutationRequest(ctx, taskDefinitionsPath, body, request.IdempotencyKey)
	if err != nil {
		return TaskDefinitionVersionSummary{}, false, err
	}
	response := expectMutationResponse(&version, func(reply TaskDefinitionVersionSummary) bool {
		return reply.Name == request.Name && reply.Scope == TenantScope
	})
	status, err := client.send(httpRequest, replayMutation, response, defaultResponseLimit, http.StatusCreated, http.StatusOK)
	return version, status == http.StatusCreated && err == nil, err
}

// UpdateTaskDefinition changes metadata without registering a version. It cannot
// change global definitions.
// It is never retried, because a repeat can overwrite a concurrent change. After
// an uncertain outcome, read the definition before updating it again.
func (client *Client) UpdateTaskDefinition(ctx context.Context, name string, update UpdateTaskDefinitionRequest) (TaskDefinition, error) {
	ctx, cancel := context.WithTimeout(ctx, client.retry.operationTimeout)
	defer cancel()

	body, err := json.Marshal(update)
	if err != nil {
		return TaskDefinition{}, fmt.Errorf("encode task definition update: %w", err)
	}
	request, err := client.newRequest(ctx, http.MethodPatch, taskDefinitionsPath+"/"+url.PathEscape(name), body)
	if err != nil {
		return TaskDefinition{}, err
	}
	var definition TaskDefinition
	response := expectMutationResponse(&definition, func(reply TaskDefinition) bool {
		return reply.Name == name && reply.Scope == TenantScope
	})
	_, err = client.send(request, replayNever, response, defaultResponseLimit, http.StatusOK)
	return definition, err
}

func (client *Client) ListTaskDefinitions(ctx context.Context, options ListTaskDefinitionsOptions) (TaskDefinitionPage, error) {
	query := pageParameters(options.Scope, options.Limit)
	if options.AfterName != "" {
		query.Set("after_name", options.AfterName)
	}
	var page TaskDefinitionPage
	err := client.get(ctx, taskDefinitionsPath, query, &page, defaultResponseLimit)
	return page, err
}

func (client *Client) ListTaskDefinitionVersions(ctx context.Context, name string, options ListTaskDefinitionVersionsOptions) (TaskDefinitionVersionPage, error) {
	query := pageParameters(options.Scope, options.Limit)
	if options.AfterVersion != 0 {
		query.Set("after_version", strconv.FormatInt(options.AfterVersion, 10))
	}
	var page TaskDefinitionVersionPage
	err := client.get(ctx, taskDefinitionsPath+"/"+url.PathEscape(name)+"/versions", query, &page, defaultResponseLimit)
	return page, err
}

func (client *Client) GetTaskDefinitionVersion(ctx context.Context, name string, version int64, options GetTaskDefinitionVersionOptions) (TaskDefinitionVersion, error) {
	path := taskDefinitionsPath + "/" + url.PathEscape(name) + "/versions/" + strconv.FormatInt(version, 10)
	var contract TaskDefinitionVersion
	err := client.get(ctx, path, pageParameters(options.Scope, 0), &contract, defaultResponseLimit)
	return contract, err
}

func pageParameters(scope DefinitionScope, limit int) url.Values {
	query := make(url.Values)
	if scope != "" {
		query.Set("scope", string(scope))
	}
	if limit != 0 {
		query.Set("limit", strconv.Itoa(limit))
	}
	return query
}

func (client *Client) newMutationRequest(ctx context.Context, path string, body []byte, key string) (*http.Request, error) {
	if !validClientOperationKey(key) {
		return nil, errors.New("a printable Idempotency-Key of 1 to 128 bytes is required")
	}
	request, err := client.newRequest(ctx, http.MethodPost, path, body)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Idempotency-Key", key)
	return request, nil
}

func (client *Client) get(ctx context.Context, path string, query url.Values, target any, limit int64) error {
	ctx, cancel := context.WithTimeout(ctx, client.retry.operationTimeout)
	defer cancel()
	request, err := client.newRequest(ctx, http.MethodGet, path, nil)
	if err != nil {
		return err
	}
	request.URL.RawQuery = query.Encode()
	_, err = client.send(request, replayRead, func(body []byte) error {
		return decodePublicResponse(body, target)
	}, limit, http.StatusOK)
	return err
}

type clientAttemptResult struct {
	status     int
	retryable  bool
	ambiguous  bool
	retryAfter time.Duration
	body       []byte
	err        error
}

// The caller owns the operation timeout so it also covers request encoding
// and response validation. Each HTTP round trip has its own shorter budget.
func (client *Client) send(request *http.Request, replay replayClass, decode func([]byte) error, limit int64, successes ...int) (int, error) {
	ctx := request.Context()
	unknown := false
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return 0, &RequestError{Attempts: attempt - 1, OutcomeUnknown: unknown, err: err}
		}
		result := client.sendAttempt(request, limit, successes)
		unknown = unknown || request.Method != http.MethodGet && result.ambiguous
		if err := ctx.Err(); err != nil {
			return result.status, &RequestError{
				Attempts: attempt,
				OutcomeUnknown: unknown ||
					request.Method != http.MethodGet && result.err == nil,
				err: err,
			}
		}
		if result.err == nil {
			if err := decode(result.body); err != nil {
				return result.status, &RequestError{
					Attempts:       attempt,
					OutcomeUnknown: request.Method != http.MethodGet,
					err:            errors.New("invalid engine API success response"),
				}
			}
			if err := ctx.Err(); err != nil {
				return result.status, &RequestError{Attempts: attempt, OutcomeUnknown: request.Method != http.MethodGet, err: err}
			}
			return result.status, nil
		}
		failure := &RequestError{Attempts: attempt, OutcomeUnknown: unknown, err: result.err}
		if replay == replayNever || !result.retryable || attempt > client.retry.MaxRetries {
			return result.status, failure
		}
		delay := max(client.retry.delay(attempt-1, rand.Int64N), result.retryAfter)
		if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= delay {
			return result.status, failure
		}
		select {
		case <-ctx.Done():
			failure.err = ctx.Err()
			return result.status, failure
		case <-time.After(delay):
		}
	}
}

func (client *Client) sendAttempt(original *http.Request, limit int64, successes []int) clientAttemptResult {
	request := original.Clone(original.Context())
	if original.GetBody != nil {
		body, err := original.GetBody()
		if err != nil {
			return clientAttemptResult{err: client.requestError("replay engine API request", err)}
		}
		request.Body = body
	}
	response, err := client.httpClient.Do(request)
	if err != nil {
		var certificate *tls.CertificateVerificationError
		return clientAttemptResult{
			retryable: transientClientError(err),
			ambiguous: !errors.As(err, &certificate),
			err:       client.requestError("request engine API", err),
		}
	}

	status := response.StatusCode
	success := slices.Contains(successes, status)
	retryable := retryableClientStatus(status)
	body, readErr := readResponseBody(response, limit)
	if !success {
		return clientAttemptResult{
			status:     status,
			retryable:  retryable,
			ambiguous:  status >= 500 || status == http.StatusRequestTimeout || status >= 200 && status < 300,
			retryAfter: retryAfterDelay(response.Header.Get("Retry-After"), time.Now()),
			err:        client.readAPIError(status, body),
		}
	}
	if readErr != nil {
		return clientAttemptResult{
			status:    status,
			retryable: transientClientError(readErr),
			ambiguous: true,
			err:       client.requestError("read engine API response", readErr),
		}
	}
	if int64(len(body)) > limit {
		return clientAttemptResult{
			status:    status,
			ambiguous: true,
			err:       fmt.Errorf("engine API response exceeded %d bytes", limit),
		}
	}
	return clientAttemptResult{status: status, body: body}
}

// APIError describes an unsuccessful HTTP response from the engine.
type APIError struct {
	StatusCode int
	Code       string
	Message    string
}

func (err *APIError) Error() string {
	if err.Code == "" {
		return fmt.Sprintf("engine API returned HTTP %d", err.StatusCode)
	}
	return fmt.Sprintf("engine API returned HTTP %d (%s): %s", err.StatusCode, err.Code, err.Message)
}

func (client *Client) readAPIError(status int, body []byte) *APIError {
	var response protocol.ErrorResponse
	result := &APIError{StatusCode: status}
	if json.Unmarshal(body, &response) == nil {
		result.Code = client.redact(response.Error.Code)
		result.Message = client.redact(response.Error.Message)
	}
	return result
}

// SubmitTask returns created=false when the engine replays a committed key.
func (client *Client) SubmitTask(ctx context.Context, submission SubmitTaskRequest) (TaskExecution, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, client.retry.operationTimeout)
	defer cancel()

	var accepted TaskExecution
	body, err := json.Marshal(submission)
	if err != nil {
		return TaskExecution{}, false, err
	}
	request, err := client.newMutationRequest(ctx, tasksPath, body, submission.IdempotencyKey)
	if err != nil {
		return TaskExecution{}, false, err
	}
	if submission.CorrelationID != "" {
		request.Header.Set("X-Correlation-ID", submission.CorrelationID)
	}
	response := expectMutationResponse(&accepted, func(reply TaskExecution) bool {
		return matchesSubmittedTask(reply, submission.Definition)
	})
	status, err := client.send(request, replayMutation, response, defaultResponseLimit, http.StatusAccepted, http.StatusOK)
	return accepted, status == http.StatusAccepted && err == nil, err
}

func (client *Client) GetTask(ctx context.Context, taskID string) (TaskExecution, error) {
	var task TaskExecution
	err := client.get(ctx, tasksPath+"/"+url.PathEscape(taskID), nil, &task, defaultResponseLimit)
	return task, err
}

func (client *Client) ListTasks(ctx context.Context, options ListTasksOptions) (TaskPage, error) {
	query := pageParameters("", options.Limit)
	if options.AfterID != "" {
		query.Set("after_id", options.AfterID)
	}
	if options.Status != "" {
		query.Set("status", options.Status)
	}
	var page TaskPage
	err := client.get(ctx, tasksPath, query, &page, defaultResponseLimit)
	return page, err
}

func (client *Client) ListTaskAttempts(ctx context.Context, taskID string, options ListTaskAttemptsOptions) (TaskAttemptPage, error) {
	query := pageParameters("", options.Limit)
	if options.AfterNumber != 0 {
		query.Set("after_number", strconv.Itoa(options.AfterNumber))
	}
	var page TaskAttemptPage
	err := client.get(ctx, tasksPath+"/"+url.PathEscape(taskID)+"/attempts", query, &page, defaultResponseLimit)
	return page, err
}

// RegisterWorkflowDefinition allocates an immutable version. Retry an
// uncertain response using the same request and idempotency key.
func (client *Client) RegisterWorkflowDefinition(ctx context.Context, registration RegisterWorkflowDefinitionRequest) (WorkflowDefinitionVersionSummary, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, client.retry.operationTimeout)
	defer cancel()

	var version WorkflowDefinitionVersionSummary
	body, err := json.Marshal(registration)
	if err != nil {
		return WorkflowDefinitionVersionSummary{}, false, err
	}
	request, err := client.newMutationRequest(ctx, workflowDefinitionsPath, body, registration.IdempotencyKey)
	if err != nil {
		return WorkflowDefinitionVersionSummary{}, false, err
	}
	response := expectMutationResponse(&version, func(reply WorkflowDefinitionVersionSummary) bool {
		return reply.Name == registration.Name && identity.ValidDurableIdentifier(reply.ID) &&
			identity.ValidDurableIdentifier(reply.WorkflowDefinitionID)
	})
	status, err := client.send(request, replayMutation, response, defaultResponseLimit, http.StatusCreated, http.StatusOK)
	return version, status == http.StatusCreated && err == nil, err
}

// UpdateWorkflowDefinition changes metadata without registering a version.
// It is never retried, because a repeat can overwrite a concurrent change. After
// an uncertain outcome, read the definition before updating it again.
func (client *Client) UpdateWorkflowDefinition(ctx context.Context, name string, update UpdateWorkflowDefinitionRequest) (WorkflowDefinition, error) {
	ctx, cancel := context.WithTimeout(ctx, client.retry.operationTimeout)
	defer cancel()

	body, err := json.Marshal(update)
	if err != nil {
		return WorkflowDefinition{}, fmt.Errorf("encode workflow definition update: %w", err)
	}
	request, err := client.newRequest(ctx, http.MethodPatch, workflowDefinitionsPath+"/"+url.PathEscape(name), body)
	if err != nil {
		return WorkflowDefinition{}, err
	}
	var definition WorkflowDefinition
	response := expectMutationResponse(&definition, func(reply WorkflowDefinition) bool {
		return reply.Name == name
	})
	_, err = client.send(request, replayNever, response, defaultResponseLimit, http.StatusOK)
	return definition, err
}

func (client *Client) ListWorkflowDefinitions(ctx context.Context, options ListWorkflowDefinitionsOptions) (WorkflowDefinitionPage, error) {
	query := pageParameters("", options.Limit)
	if options.AfterName != "" {
		query.Set("after_name", options.AfterName)
	}
	var page WorkflowDefinitionPage
	err := client.get(ctx, workflowDefinitionsPath, query, &page, defaultResponseLimit)
	return page, err
}

func (client *Client) ListWorkflowDefinitionVersions(ctx context.Context, name string, options ListWorkflowDefinitionVersionsOptions) (WorkflowDefinitionVersionPage, error) {
	query := pageParameters("", options.Limit)
	if options.AfterVersion != 0 {
		query.Set("after_version", strconv.FormatInt(options.AfterVersion, 10))
	}
	var page WorkflowDefinitionVersionPage
	err := client.get(ctx, workflowDefinitionsPath+"/"+url.PathEscape(name)+"/versions", query, &page, defaultResponseLimit)
	return page, err
}

func (client *Client) GetWorkflowDefinitionVersion(ctx context.Context, name string, version int64) (WorkflowDefinitionVersion, error) {
	path := workflowDefinitionsPath + "/" + url.PathEscape(name) + "/versions/" + strconv.FormatInt(version, 10)
	var contract WorkflowDefinitionVersion
	err := client.get(ctx, path, nil, &contract, workflowVersionResponseLimit)
	return contract, err
}

func (client *Client) ListTaskSuspensions(ctx context.Context, taskID string, options ListTaskSuspensionsOptions) (TaskSuspensionPage, error) {
	query := pageParameters("", options.Limit)
	if options.AfterNumber != 0 {
		query.Set("after_number", strconv.Itoa(options.AfterNumber))
	}
	var page TaskSuspensionPage
	err := client.get(ctx, taskSuspensionsPath(taskID), query, &page, defaultResponseLimit)
	return page, err
}

func (client *Client) GetTaskSuspension(ctx context.Context, taskID, suspensionID string) (TaskSuspension, error) {
	var result TaskSuspension
	const historyResponseLimit = 448<<10 + 32<<10
	err := client.get(ctx, taskSuspensionsPath(taskID)+"/"+url.PathEscape(suspensionID), nil, &result, historyResponseLimit)
	return result, err
}

// ResumeTask submits input to an exact suspension. Reuse the key and input
// when retrying an uncertain outcome.
func (client *Client) ResumeTask(ctx context.Context, taskID, suspensionID string, input ResumeTaskRequest) (TaskSuspensionTransition, error) {
	if len(input.Input) == 0 {
		return TaskSuspensionTransition{}, errors.New("resume input must contain a JSON value")
	}
	return client.postSuspensionTransition(ctx, taskID, suspensionID, "resume", input.IdempotencyKey, input)
}

// TerminateTaskSuspension ends a waiting suspension with a consumer-supplied reason.
func (client *Client) TerminateTaskSuspension(ctx context.Context, taskID, suspensionID string, input TerminateTaskSuspensionRequest) (TaskSuspensionTransition, error) {
	return client.postSuspensionTransition(ctx, taskID, suspensionID, "terminate", input.IdempotencyKey, input)
}

func (client *Client) postSuspensionTransition(ctx context.Context, taskID, suspensionID, action, key string, input any) (TaskSuspensionTransition, error) {
	ctx, cancel := context.WithTimeout(ctx, client.retry.operationTimeout)
	defer cancel()

	var result TaskSuspensionTransition
	body, err := json.Marshal(input)
	if err != nil {
		return TaskSuspensionTransition{}, err
	}
	path := taskSuspensionsPath(taskID) + "/" + url.PathEscape(suspensionID) + "/" + action
	request, err := client.newMutationRequest(ctx, path, body, key)
	if err != nil {
		return TaskSuspensionTransition{}, err
	}
	response := expectMutationResponse(&result, func(reply TaskSuspensionTransition) bool {
		return matchesSuspensionTransition(reply, suspensionID, action)
	})
	_, err = client.send(request, replayMutation, response, 4<<10, http.StatusOK)
	return result, err
}

func taskSuspensionsPath(taskID string) string {
	return tasksPath + "/" + url.PathEscape(taskID) + "/suspensions"
}

const workflowRunsPath = "/v1/workflow-runs"

// SubmitWorkflow returns created=false when the engine replays a committed
// submission. Retry an uncertain outcome with the original request and key.
func (client *Client) SubmitWorkflow(ctx context.Context, submission SubmitWorkflowRequest) (WorkflowRunSummary, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, client.retry.operationTimeout)
	defer cancel()

	var run WorkflowRunSummary
	if len(submission.Input) == 0 || (submission.Definition == nil) == (submission.InlineDefinition == nil) {
		return WorkflowRunSummary{}, false, errors.New("workflow submission requires input and exactly one definition mode")
	}
	body, err := json.Marshal(submission)
	if err != nil {
		return WorkflowRunSummary{}, false, fmt.Errorf("encode workflow submission: %w", err)
	}
	request, err := client.newMutationRequest(ctx, workflowRunsPath, body, submission.IdempotencyKey)
	if err != nil {
		return WorkflowRunSummary{}, false, err
	}
	if submission.CorrelationID != "" {
		request.Header.Set("X-Correlation-ID", submission.CorrelationID)
	}
	response := expectMutationResponse(&run, func(reply WorkflowRunSummary) bool {
		return matchesSubmittedWorkflow(reply, submission.Definition)
	})
	status, err := client.send(request, replayMutation, response, defaultResponseLimit, http.StatusAccepted, http.StatusOK)
	return run, status == http.StatusAccepted && err == nil, err
}

func (client *Client) GetWorkflowRun(ctx context.Context, runID string) (WorkflowRun, error) {
	var run WorkflowRun
	err := client.get(ctx, workflowRunsPath+"/"+url.PathEscape(runID), nil, &run, defaultResponseLimit)
	return run, err
}

func (client *Client) ListWorkflowRuns(ctx context.Context, options ListWorkflowRunsOptions) (WorkflowRunPage, error) {
	query := pageParameters("", options.Limit)
	if options.AfterID != "" {
		query.Set("after_id", options.AfterID)
	}
	if options.ScheduleID != "" {
		query.Set("schedule_id", options.ScheduleID)
	}
	var page WorkflowRunPage
	err := client.get(ctx, workflowRunsPath, query, &page, defaultResponseLimit)
	return page, err
}

func (client *Client) ListWorkflowNodes(ctx context.Context, runID string, options ListWorkflowNodesOptions) (WorkflowRunNodePage, error) {
	query := pageParameters("", options.Limit)
	if options.AfterKey != "" {
		query.Set("after_key", options.AfterKey)
	}
	var page WorkflowRunNodePage
	err := client.get(ctx, workflowNodesPath(runID), query, &page, defaultResponseLimit)
	return page, err
}

func (client *Client) GetWorkflowNode(ctx context.Context, runID, nodeKey string) (WorkflowRunNode, error) {
	var node WorkflowRunNode
	err := client.get(ctx, workflowNodesPath(runID)+"/"+url.PathEscape(nodeKey), nil, &node, defaultResponseLimit)
	return node, err
}

func workflowNodesPath(runID string) string {
	return workflowRunsPath + "/" + url.PathEscape(runID) + "/nodes"
}

const schedulesPath = "/v1/schedules"

// CreateSchedule returns created=false with the schedule's current state when
// the engine replays a key. It is never retried, because deleting a schedule
// releases its key and a repeat can then create another one. After an uncertain
// outcome, look for the schedule with ListSchedules before creating it again.
func (client *Client) CreateSchedule(ctx context.Context, creation CreateScheduleRequest) (Schedule, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, client.retry.operationTimeout)
	defer cancel()

	if len(creation.Input) == 0 {
		return Schedule{}, false, errors.New("schedule input must contain a JSON value")
	}
	body, err := json.Marshal(creation)
	if err != nil {
		return Schedule{}, false, fmt.Errorf("encode schedule creation: %w", err)
	}
	request, err := client.newMutationRequest(ctx, schedulesPath, body, creation.IdempotencyKey)
	if err != nil {
		return Schedule{}, false, err
	}
	// net/http resends a keyed request after losing a reused connection if it
	// can rewind the body.
	request.GetBody = nil

	var schedule Schedule
	response := expectMutationResponse(&schedule, func(reply Schedule) bool {
		return matchesCreatedSchedule(reply, creation)
	})
	status, err := client.send(request, replayNever, response, defaultResponseLimit, http.StatusCreated, http.StatusOK)
	return schedule, status == http.StatusCreated && err == nil, err
}

func (client *Client) GetSchedule(ctx context.Context, scheduleID string) (Schedule, error) {
	var schedule Schedule
	err := client.get(ctx, schedulePath(scheduleID), nil, &schedule, defaultResponseLimit)
	return schedule, err
}

func (client *Client) ListSchedules(ctx context.Context, options ListSchedulesOptions) (SchedulePage, error) {
	query := pageParameters("", options.Limit)
	if options.AfterID != "" {
		query.Set("after_id", options.AfterID)
	}
	var page SchedulePage
	err := client.get(ctx, schedulesPath, query, &page, defaultResponseLimit)
	return page, err
}

// UpdateSchedule changes the supplied fields. It is never retried, because a
// repeated update can restart the interval or overwrite a concurrent change.
// After an uncertain outcome, read the schedule before updating it again.
func (client *Client) UpdateSchedule(ctx context.Context, scheduleID string, update UpdateScheduleRequest) (Schedule, error) {
	ctx, cancel := context.WithTimeout(ctx, client.retry.operationTimeout)
	defer cancel()

	body, err := json.Marshal(update)
	if err != nil {
		return Schedule{}, fmt.Errorf("encode schedule update: %w", err)
	}
	return client.changeSchedule(ctx, http.MethodPatch, schedulePath(scheduleID), body, func(reply Schedule) bool {
		return reply.ID == scheduleID
	})
}

// PauseSchedule stops creating runs. Existing runs continue. Pausing a paused
// schedule changes nothing. It is never retried, because a repeat can undo a
// concurrent resume. After an uncertain outcome, read the schedule before
// pausing it again.
func (client *Client) PauseSchedule(ctx context.Context, scheduleID string) (Schedule, error) {
	return client.transitionSchedule(ctx, scheduleID, "pause", SchedulePaused)
}

// ResumeSchedule continues from the current time and clears LastError. An
// overdue one-time schedule creates its run promptly.
// Resuming an active schedule changes nothing. It is never retried, because a
// repeat can undo a concurrent pause. After an uncertain outcome, read the
// schedule before resuming it again.
func (client *Client) ResumeSchedule(ctx context.Context, scheduleID string) (Schedule, error) {
	return client.transitionSchedule(ctx, scheduleID, "resume", ScheduleActive)
}

// DeleteSchedule removes a schedule and keeps its runs. When a response is lost
// after the engine commits, the retry fails with HTTP 404 and OutcomeUnknown
// set on RequestError. The schedule no longer exists in that case.
func (client *Client) DeleteSchedule(ctx context.Context, scheduleID string) error {
	ctx, cancel := context.WithTimeout(ctx, client.retry.operationTimeout)
	defer cancel()

	request, err := client.newRequest(ctx, http.MethodDelete, schedulePath(scheduleID), nil)
	if err != nil {
		return err
	}
	_, err = client.send(request, replayDelete, expectNoContent, defaultResponseLimit, http.StatusNoContent)
	return err
}

func (client *Client) transitionSchedule(ctx context.Context, scheduleID, action string, target ScheduleStatus) (Schedule, error) {
	ctx, cancel := context.WithTimeout(ctx, client.retry.operationTimeout)
	defer cancel()

	return client.changeSchedule(ctx, http.MethodPost, schedulePath(scheduleID)+"/"+action, nil, func(reply Schedule) bool {
		return reply.ID == scheduleID && reply.Status == target
	})
}

// changeSchedule sends a change once. A repeat can overwrite a concurrent
// change. The caller owns the operation timeout.
func (client *Client) changeSchedule(ctx context.Context, method, path string, body []byte, matches func(Schedule) bool) (Schedule, error) {
	request, err := client.newRequest(ctx, method, path, body)
	if err != nil {
		return Schedule{}, err
	}
	var schedule Schedule
	response := expectMutationResponse(&schedule, matches)
	_, err = client.send(request, replayNever, response, defaultResponseLimit, http.StatusOK)
	return schedule, err
}

func schedulePath(scheduleID string) string {
	return schedulesPath + "/" + url.PathEscape(scheduleID)
}
