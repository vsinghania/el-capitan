package workflow

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	taskDefinitionsPath          = "/v1/task-definitions"
	workflowDefinitionsPath      = "/v1/workflow-definitions"
	defaultResponseLimit         = 1 << 20
	workflowVersionResponseLimit = defaultResponseLimit + 256<<10
)

// Client manages definitions and executions through the engine's HTTP API.
type Client struct {
	baseURL    string
	apiKey     string
	httpClient *http.Client
}

type ClientOptions struct {
	Endpoint string
	APIKey   string
}

func NewClient(options ClientOptions) (*Client, error) {
	parsed, err := url.Parse(options.Endpoint)
	if err != nil || parsed.Hostname() == "" || parsed.User != nil ||
		parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" ||
		(parsed.Scheme != "http" && parsed.Scheme != "https") {
		return nil, errors.New("service URL must be an HTTP or HTTPS base URL")
	}
	host := parsed.Hostname()
	if parsed.Scheme == "http" && !strings.EqualFold(host, "localhost") && !net.ParseIP(host).IsLoopback() {
		return nil, errors.New("a non-loopback engine endpoint requires HTTPS")
	}
	if !printableAPIKey(options.APIKey) {
		return nil, errors.New("a valid API key is required")
	}
	return &Client{
		baseURL: strings.TrimRight(parsed.String(), "/"),
		apiKey:  options.APIKey,
		httpClient: &http.Client{
			Timeout:       5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

// RegisterTaskDefinition returns created=false when the engine replays a key.
// Retry an uncertain outcome with the same request and IdempotencyKey.
func (client *Client) RegisterTaskDefinition(ctx context.Context, request RegisterTaskDefinitionRequest) (TaskDefinitionVersionSummary, bool, error) {
	var version TaskDefinitionVersionSummary
	body, err := json.Marshal(request)
	if err != nil {
		return version, false, fmt.Errorf("encode task definition registration: %w", err)
	}
	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, client.baseURL+taskDefinitionsPath, bytes.NewReader(body))
	if err != nil {
		return version, false, err
	}
	httpRequest.Header.Set("Content-Type", "application/json")
	httpRequest.Header.Set("Idempotency-Key", request.IdempotencyKey)
	status, err := client.send(httpRequest, &version, http.StatusCreated, http.StatusOK)
	return version, status == http.StatusCreated && err == nil, err
}

func (client *Client) ListTaskDefinitions(ctx context.Context, options ListTaskDefinitionsOptions) (TaskDefinitionPage, error) {
	query := pageParameters(options.Scope, options.Limit)
	if options.AfterName != "" {
		query.Set("after_name", options.AfterName)
	}
	var page TaskDefinitionPage
	err := client.get(ctx, taskDefinitionsPath, query, &page)
	return page, err
}

func (client *Client) ListTaskDefinitionVersions(ctx context.Context, name string, options ListTaskDefinitionVersionsOptions) (TaskDefinitionVersionPage, error) {
	query := pageParameters(options.Scope, options.Limit)
	if options.AfterVersion != 0 {
		query.Set("after_version", strconv.FormatInt(options.AfterVersion, 10))
	}
	var page TaskDefinitionVersionPage
	err := client.get(ctx, taskDefinitionsPath+"/"+url.PathEscape(name)+"/versions", query, &page)
	return page, err
}

func (client *Client) GetTaskDefinitionVersion(ctx context.Context, name string, version int64, options GetTaskDefinitionVersionOptions) (TaskDefinitionVersion, error) {
	path := taskDefinitionsPath + "/" + url.PathEscape(name) + "/versions/" + strconv.FormatInt(version, 10)
	var contract TaskDefinitionVersion
	err := client.get(ctx, path, pageParameters(options.Scope, 0), &contract)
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

func (client *Client) get(ctx context.Context, path string, query url.Values, target any) error {
	return client.getBounded(ctx, path, query, target, defaultResponseLimit)
}

func (client *Client) getBounded(ctx context.Context, path string, query url.Values, target any, limit int64) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, client.baseURL+path, nil)
	if err != nil {
		return err
	}
	request.URL.RawQuery = query.Encode()
	_, err = client.sendBounded(request, target, limit, http.StatusOK)
	return err
}

func (client *Client) send(request *http.Request, target any, successStatuses ...int) (int, error) {
	return client.sendBounded(request, target, defaultResponseLimit, successStatuses...)
}

func (client *Client) sendBounded(request *http.Request, target any, limit int64, successStatuses ...int) (int, error) {
	request.Header.Set("Accept", "application/json")
	request.Header.Set("Authorization", "Bearer "+client.apiKey)
	response, err := client.httpClient.Do(request)
	if err != nil {
		return 0, client.requestError("request engine API", err)
	}
	defer response.Body.Close()

	body, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if !slices.Contains(successStatuses, response.StatusCode) {
		return response.StatusCode, client.readAPIError(response.StatusCode, body)
	}
	if err != nil {
		return response.StatusCode, client.requestError("read engine API response", err)
	}
	if int64(len(body)) > limit {
		return response.StatusCode, fmt.Errorf("engine API response exceeded %d bytes", limit)
	}
	if err := json.Unmarshal(body, target); err != nil {
		return response.StatusCode, fmt.Errorf("decode engine API response: %w", err)
	}
	return response.StatusCode, nil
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
	var response struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	result := &APIError{StatusCode: status}
	if json.Unmarshal(body, &response) == nil {
		result.Code = strings.ReplaceAll(response.Error.Code, client.apiKey, "[redacted]")
		result.Message = strings.ReplaceAll(response.Error.Message, client.apiKey, "[redacted]")
	}
	return result
}

func printableAPIKey(key string) bool {
	if key == "" || len(key) > 256 {
		return false
	}
	for _, character := range key {
		if character < 0x21 || character > 0x7e {
			return false
		}
	}
	return true
}

func (client *Client) requestError(operation string, err error) error {
	if strings.Contains(err.Error(), client.apiKey) {
		return fmt.Errorf("%s: %s", operation, strings.ReplaceAll(err.Error(), client.apiKey, "[redacted]"))
	}
	return fmt.Errorf("%s: %w", operation, err)
}

// SubmitTask returns created=false when the engine replays a committed key.
func (client *Client) SubmitTask(ctx context.Context, submission SubmitTaskRequest) (TaskExecution, bool, error) {
	var accepted TaskExecution
	body, err := json.Marshal(submission)
	if err != nil {
		return accepted, false, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, client.baseURL+tasksPath, bytes.NewReader(body))
	if err != nil {
		return accepted, false, err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", submission.IdempotencyKey)
	if submission.CorrelationID != "" {
		request.Header.Set("X-Correlation-ID", submission.CorrelationID)
	}
	status, err := client.send(request, &accepted, http.StatusAccepted, http.StatusOK)
	return accepted, status == http.StatusAccepted && err == nil, err
}

func (client *Client) GetTask(ctx context.Context, taskID string) (TaskExecution, error) {
	var task TaskExecution
	err := client.get(ctx, tasksPath+"/"+url.PathEscape(taskID), nil, &task)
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
	err := client.get(ctx, tasksPath, query, &page)
	return page, err
}

func (client *Client) ListTaskAttempts(ctx context.Context, taskID string, options ListTaskAttemptsOptions) (TaskAttemptPage, error) {
	query := pageParameters("", options.Limit)
	if options.AfterNumber != 0 {
		query.Set("after_number", strconv.Itoa(options.AfterNumber))
	}
	var page TaskAttemptPage
	err := client.get(ctx, tasksPath+"/"+url.PathEscape(taskID)+"/attempts", query, &page)
	return page, err
}

// RegisterWorkflowDefinition allocates an immutable version. Retry an
// uncertain response using the same request and idempotency key.
func (client *Client) RegisterWorkflowDefinition(ctx context.Context, registration RegisterWorkflowDefinitionRequest) (WorkflowDefinitionVersionSummary, bool, error) {
	var version WorkflowDefinitionVersionSummary
	body, err := json.Marshal(registration)
	if err != nil {
		return version, false, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, client.baseURL+workflowDefinitionsPath, bytes.NewReader(body))
	if err != nil {
		return version, false, err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", registration.IdempotencyKey)
	status, err := client.send(request, &version, http.StatusCreated, http.StatusOK)
	return version, status == http.StatusCreated && err == nil, err
}

func (client *Client) ListWorkflowDefinitions(ctx context.Context, options ListWorkflowDefinitionsOptions) (WorkflowDefinitionPage, error) {
	query := pageParameters("", options.Limit)
	if options.AfterName != "" {
		query.Set("after_name", options.AfterName)
	}
	var page WorkflowDefinitionPage
	err := client.get(ctx, workflowDefinitionsPath, query, &page)
	return page, err
}

func (client *Client) ListWorkflowDefinitionVersions(ctx context.Context, name string, options ListWorkflowDefinitionVersionsOptions) (WorkflowDefinitionVersionPage, error) {
	query := pageParameters("", options.Limit)
	if options.AfterVersion != 0 {
		query.Set("after_version", strconv.FormatInt(options.AfterVersion, 10))
	}
	var page WorkflowDefinitionVersionPage
	err := client.get(ctx, workflowDefinitionsPath+"/"+url.PathEscape(name)+"/versions", query, &page)
	return page, err
}

func (client *Client) GetWorkflowDefinitionVersion(ctx context.Context, name string, version int64) (WorkflowDefinitionVersion, error) {
	path := workflowDefinitionsPath + "/" + url.PathEscape(name) + "/versions/" + strconv.FormatInt(version, 10)
	var contract WorkflowDefinitionVersion
	err := client.getBounded(ctx, path, nil, &contract, workflowVersionResponseLimit)
	return contract, err
}

func (client *Client) ListTaskSuspensions(ctx context.Context, taskID string, options ListTaskSuspensionsOptions) (TaskSuspensionPage, error) {
	query := pageParameters("", options.Limit)
	if options.AfterNumber != 0 {
		query.Set("after_number", strconv.Itoa(options.AfterNumber))
	}
	var page TaskSuspensionPage
	err := client.get(ctx, taskSuspensionsPath(taskID), query, &page)
	return page, err
}

func (client *Client) GetTaskSuspension(ctx context.Context, taskID, suspensionID string) (TaskSuspension, error) {
	var result TaskSuspension
	const historyResponseLimit = 448<<10 + 32<<10
	err := client.getBounded(ctx, taskSuspensionsPath(taskID)+"/"+url.PathEscape(suspensionID), nil, &result, historyResponseLimit)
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
	var result TaskSuspensionTransition
	body, err := json.Marshal(input)
	if err != nil {
		return result, err
	}
	target := client.baseURL + taskSuspensionsPath(taskID) + "/" + url.PathEscape(suspensionID) + "/" + action
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return result, err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", key)
	_, err = client.sendBounded(request, &result, 4<<10, http.StatusOK)
	return result, err
}

func taskSuspensionsPath(taskID string) string {
	return tasksPath + "/" + url.PathEscape(taskID) + "/suspensions"
}

const workflowRunsPath = "/v1/workflow-runs"

// SubmitWorkflow returns created=false when the engine replays a committed
// submission. Retry an uncertain outcome with the original request and key.
func (client *Client) SubmitWorkflow(ctx context.Context, submission SubmitWorkflowRequest) (WorkflowRunSummary, bool, error) {
	var run WorkflowRunSummary
	if len(submission.Input) == 0 || (submission.Definition == nil) == (submission.InlineDefinition == nil) {
		return run, false, errors.New("workflow submission requires input and exactly one definition mode")
	}
	body, err := json.Marshal(submission)
	if err != nil {
		return run, false, fmt.Errorf("encode workflow submission: %w", err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, client.baseURL+workflowRunsPath, bytes.NewReader(body))
	if err != nil {
		return run, false, err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", submission.IdempotencyKey)
	if submission.CorrelationID != "" {
		request.Header.Set("X-Correlation-ID", submission.CorrelationID)
	}
	status, err := client.send(request, &run, http.StatusAccepted, http.StatusOK)
	return run, status == http.StatusAccepted && err == nil, err
}

func (client *Client) GetWorkflowRun(ctx context.Context, runID string) (WorkflowRun, error) {
	var run WorkflowRun
	err := client.get(ctx, workflowRunsPath+"/"+url.PathEscape(runID), nil, &run)
	return run, err
}

func (client *Client) ListWorkflowRuns(ctx context.Context, options ListWorkflowRunsOptions) (WorkflowRunPage, error) {
	query := pageParameters("", options.Limit)
	if options.AfterID != "" {
		query.Set("after_id", options.AfterID)
	}
	var page WorkflowRunPage
	err := client.get(ctx, workflowRunsPath, query, &page)
	return page, err
}

func (client *Client) ListWorkflowNodes(ctx context.Context, runID string, options ListWorkflowNodesOptions) (WorkflowRunNodePage, error) {
	query := pageParameters("", options.Limit)
	if options.AfterKey != "" {
		query.Set("after_key", options.AfterKey)
	}
	var page WorkflowRunNodePage
	err := client.get(ctx, workflowNodesPath(runID), query, &page)
	return page, err
}

func (client *Client) GetWorkflowNode(ctx context.Context, runID, nodeKey string) (WorkflowRunNode, error) {
	var node WorkflowRunNode
	err := client.get(ctx, workflowNodesPath(runID)+"/"+url.PathEscape(nodeKey), nil, &node)
	return node, err
}

func workflowNodesPath(runID string) string {
	return workflowRunsPath + "/" + url.PathEscape(runID) + "/nodes"
}
