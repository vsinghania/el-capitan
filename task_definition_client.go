package workflow

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

const taskDefinitionsPath = "/v1/task-definitions"

// Client manages definitions through the engine's HTTP API.
type Client struct {
	baseURL    string
	httpClient *http.Client
}

func NewClient(serviceURL string) (*Client, error) {
	parsed, err := url.Parse(serviceURL)
	if err != nil || parsed.Hostname() == "" || parsed.User != nil ||
		parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" ||
		(parsed.Scheme != "http" && parsed.Scheme != "https") {
		return nil, errors.New("service URL must be an HTTP or HTTPS base URL")
	}
	return &Client{
		baseURL: strings.TrimRight(parsed.String(), "/"),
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
	query := pageParameters(options.Limit)
	if options.AfterName != "" {
		query.Set("after_name", options.AfterName)
	}
	var page TaskDefinitionPage
	err := client.get(ctx, taskDefinitionsPath, query, &page)
	return page, err
}

func (client *Client) ListTaskDefinitionVersions(ctx context.Context, name string, options ListTaskDefinitionVersionsOptions) (TaskDefinitionVersionPage, error) {
	query := pageParameters(options.Limit)
	if options.AfterVersion != 0 {
		query.Set("after_version", strconv.FormatInt(options.AfterVersion, 10))
	}
	var page TaskDefinitionVersionPage
	err := client.get(ctx, taskDefinitionsPath+"/"+url.PathEscape(name)+"/versions", query, &page)
	return page, err
}

func (client *Client) GetTaskDefinitionVersion(ctx context.Context, name string, version int64) (TaskDefinitionVersion, error) {
	path := taskDefinitionsPath + "/" + url.PathEscape(name) + "/versions/" + strconv.FormatInt(version, 10)
	var contract TaskDefinitionVersion
	err := client.get(ctx, path, nil, &contract)
	return contract, err
}

func pageParameters(limit int) url.Values {
	query := make(url.Values)
	if limit != 0 {
		query.Set("limit", strconv.Itoa(limit))
	}
	return query
}

func (client *Client) get(ctx context.Context, path string, query url.Values, target any) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, client.baseURL+path, nil)
	if err != nil {
		return err
	}
	request.URL.RawQuery = query.Encode()
	_, err = client.send(request, target, http.StatusOK)
	return err
}

func (client *Client) send(request *http.Request, target any, successStatuses ...int) (int, error) {
	request.Header.Set("Accept", "application/json")
	response, err := client.httpClient.Do(request)
	if err != nil {
		return 0, fmt.Errorf("task definition request: %w", err)
	}
	defer response.Body.Close()

	const maxResponseBytes = 1 << 20
	body, err := io.ReadAll(io.LimitReader(response.Body, maxResponseBytes+1))
	if !slices.Contains(successStatuses, response.StatusCode) {
		return response.StatusCode, readAPIError(response.StatusCode, body)
	}
	if err != nil {
		return response.StatusCode, fmt.Errorf("read task definition response: %w", err)
	}
	if len(body) > maxResponseBytes {
		return response.StatusCode, errors.New("task definition response exceeded 1 MiB")
	}
	if err := json.Unmarshal(body, target); err != nil {
		return response.StatusCode, fmt.Errorf("decode task definition response: %w", err)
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

func readAPIError(status int, body []byte) *APIError {
	var response struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	result := &APIError{StatusCode: status}
	if json.Unmarshal(body, &response) == nil {
		result.Code = response.Error.Code
		result.Message = response.Error.Message
	}
	return result
}
