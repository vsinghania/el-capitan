package workflow

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"syscall"
	"testing"
	"time"
)

// scheduleReply builds a complete schedule. Members carries its definition and type.
func scheduleReply(id, members string) string {
	return fmt.Sprintf(`{"id":%q,"name":"daily",%s,"status":"active","input":null,"created_at":%q,"updated_at":%q}`,
		id, members, responseTestTimestamp, responseTestTimestamp)
}

const cronReplyMembers = `"definition":{"name":"sum"},"type":"cron"`

func cronCreation() CreateScheduleRequest {
	return CreateScheduleRequest{
		IdempotencyKey: "operation-key", Name: "daily", Type: CronSchedule, CronExpression: "0 9 * * *",
		Definition: ScheduleDefinitionReference{Name: "sum"}, Input: json.RawMessage("null"),
	}
}

func TestScheduleClientSendsDocumentedRequests(t *testing.T) {
	boundary := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	update := func(update UpdateScheduleRequest) func(*Client) error {
		return func(client *Client) error {
			_, err := client.UpdateSchedule(t.Context(), "daily", update)
			return err
		}
	}
	const schedule = "/v1/schedules/daily"
	for _, test := range []struct {
		name, method, uri, key, body string
		status                       int
		send                         func(*Client) error
	}{
		{
			name: "create cron", method: http.MethodPost, uri: "/v1/schedules", key: "operation-key", status: http.StatusCreated,
			body: `{"name":"daily","definition":{"name":"sum"},"type":"cron","input":null,"cron_expression":"0 9 * * *","timezone":"Asia/Kolkata","overlap_policy":"allow","misfire_policy":"fire_once"}`,
			send: func(client *Client) error {
				creation := cronCreation()
				creation.Timezone = "Asia/Kolkata"
				creation.OverlapPolicy = ScheduleOverlapAllow
				creation.MisfirePolicy = ScheduleMisfireFireOnce
				_, _, err := client.CreateSchedule(t.Context(), creation)
				return err
			},
		},
		{
			name: "create interval", method: http.MethodPost, uri: "/v1/schedules", key: "operation-key", status: http.StatusBadRequest,
			body: `{"name":"sync","definition":{"name":"sum","version":9007199254740993},"type":"interval","input":false,"interval":"1h30m0s","initial_delay":"0s","starts_at":"2030-01-02T03:04:05Z"}`,
			send: func(client *Client) error {
				_, _, err := client.CreateSchedule(t.Context(), CreateScheduleRequest{
					IdempotencyKey: "operation-key", Name: "sync", Type: IntervalSchedule, Input: json.RawMessage("false"),
					Definition: ScheduleDefinitionReference{Name: "sum", Version: 9007199254740993},
					Interval:   (90 * time.Minute).String(), InitialDelay: time.Duration(0).String(), StartsAt: &boundary,
				})
				return err
			},
		},
		{
			name: "get", method: http.MethodGet, uri: schedule, status: http.StatusOK,
			send: func(client *Client) error {
				_, err := client.GetSchedule(t.Context(), "daily")
				return err
			},
		},
		{
			name: "list", method: http.MethodGet, uri: "/v1/schedules?after_id=first&limit=5", status: http.StatusBadRequest,
			send: func(client *Client) error {
				_, err := client.ListSchedules(t.Context(), ListSchedulesOptions{Limit: 5, AfterID: "first"})
				return err
			},
		},
		{
			name: "update omits unset fields", method: http.MethodPatch, uri: schedule, status: http.StatusOK,
			body: `{"name":"renamed"}`,
			send: update(UpdateScheduleRequest{Name: "renamed"}),
		},
		{
			name: "update clears boundaries and sets a null input", method: http.MethodPatch, uri: schedule, status: http.StatusOK,
			body: `{"definition":{"name":"sum"},"input":null,"initial_delay":"0s","starts_at":null,"ends_at":null}`,
			send: update(UpdateScheduleRequest{
				Definition: &ScheduleDefinitionReference{Name: "sum"}, Input: json.RawMessage("null"), InitialDelay: "0s",
				StartsAt: ClearScheduleBoundary(), EndsAt: ClearScheduleBoundary(),
			}),
		},
		{
			name: "update moves a boundary", method: http.MethodPatch, uri: schedule, status: http.StatusOK,
			body: `{"ends_at":"2030-01-02T03:04:05Z"}`,
			send: update(UpdateScheduleRequest{EndsAt: SetScheduleBoundary(boundary)}),
		},
		{
			name: "pause", method: http.MethodPost, uri: schedule + "/pause", status: http.StatusOK,
			send: func(client *Client) error {
				_, err := client.PauseSchedule(t.Context(), "daily")
				return err
			},
		},
		{
			name: "resume", method: http.MethodPost, uri: schedule + "/resume", status: http.StatusOK,
			send: func(client *Client) error {
				_, err := client.ResumeSchedule(t.Context(), "daily")
				return err
			},
		},
		{
			name: "delete", method: http.MethodDelete, uri: schedule, status: http.StatusNoContent,
			send: func(client *Client) error {
				return client.DeleteSchedule(t.Context(), "daily")
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := newDefinitionTestClient(t)
			client.httpClient.Transport = definitionRoundTripper(func(request *http.Request) (*http.Response, error) {
				var body []byte
				if request.Body != nil {
					defer request.Body.Close()
					var err error
					if body, err = io.ReadAll(request.Body); err != nil {
						t.Fatal(err)
					}
				}
				if request.Method != test.method || request.URL.RequestURI() != "/api"+test.uri ||
					request.Header.Get("Idempotency-Key") != test.key || string(body) != test.body {
					t.Errorf("unexpected request %s %s, key %q: %s", request.Method, request.URL.RequestURI(),
						request.Header.Get("Idempotency-Key"), body)
				}
				if test.status == http.StatusNoContent {
					return definitionTestResponse(test.status, ""), nil
				}
				return definitionTestResponse(test.status, scheduleReply("daily", cronReplyMembers)), nil
			})
			err := test.send(client)
			var rejection *APIError
			if test.status < 300 && err != nil || test.status >= 300 && !errors.As(err, &rejection) {
				t.Fatalf("HTTP %d: got %v", test.status, err)
			}
		})
	}
}

func TestScheduleClientDecodesSchedules(t *testing.T) {
	client := newDefinitionTestClient(t)
	status := http.StatusCreated
	body := scheduleReply("daily", cronReplyMembers+`,"next_run_at":"`+responseTestTimestamp+`"`)
	client.httpClient.Transport = definitionRoundTripper(func(*http.Request) (*http.Response, error) {
		return definitionTestResponse(status, body), nil
	})
	created, isNew, err := client.CreateSchedule(t.Context(), cronCreation())
	if err != nil || !isNew || created.ID != "daily" || created.Status != ScheduleActive || created.Definition.Version != 0 ||
		created.NextRunAt == nil || string(created.Input) != "null" {
		t.Fatalf("created schedule: %+v, created=%t, %v", created, isNew, err)
	}

	// A replay reports the current state, which can differ from the request.
	status = http.StatusOK
	body = scheduleReply("daily", `"definition":{"name":"sum","version":3},"type":"cron","cron_expression":"0 10 * * *"`)
	replay, isNew, err := client.CreateSchedule(t.Context(), cronCreation())
	if err != nil || isNew || replay.Definition.Version != 3 || replay.CronExpression != "0 10 * * *" {
		t.Fatalf("replayed schedule: %+v, created=%t, %v", replay, isNew, err)
	}

	body = fmt.Sprintf(`{"items":[{"id":"sync","name":"sync","definition":{"name":"sum"},"type":"interval","status":"paused",`+
		`"interval":"30m","initial_delay":"0s","last_run_id":"run","last_error":"workflow_not_found","created_at":%q,"updated_at":%q}],"next_after_id":"sync"}`,
		responseTestTimestamp, responseTestTimestamp)
	page, err := client.ListSchedules(t.Context(), ListSchedulesOptions{})
	if err != nil || len(page.Items) != 1 || page.NextAfterID != "sync" {
		t.Fatalf("schedule page: %+v, %v", page, err)
	}
	if item := page.Items[0]; item.Status != SchedulePaused || item.Interval != "30m" || item.InitialDelay != "0s" ||
		item.LastRunID != "run" || item.LastError != "workflow_not_found" || item.NextRunAt != nil {
		t.Fatalf("schedule summary: %+v", item)
	}
}

func TestScheduleClientRequiresInputAndKey(t *testing.T) {
	client := newDefinitionTestClient(t)
	client.httpClient.Transport = definitionRoundTripper(func(*http.Request) (*http.Response, error) {
		t.Error("an incomplete creation reached the engine")
		return nil, syscall.ECONNREFUSED
	})
	withoutInput, withoutKey := cronCreation(), cronCreation()
	withoutInput.Input = nil
	withoutKey.IdempotencyKey = ""
	for _, creation := range []CreateScheduleRequest{withoutInput, withoutKey} {
		if _, _, err := client.CreateSchedule(t.Context(), creation); err == nil {
			t.Fatalf("accepted incomplete creation %+v", creation)
		}
	}
}

func TestScheduleClientRetriesOnlySafeRepeats(t *testing.T) {
	for _, test := range []struct {
		name         string
		success      int
		wantAttempts int
		send         func(*Client) error
	}{
		{"create", http.StatusOK, 3, func(client *Client) error {
			_, _, err := client.CreateSchedule(t.Context(), cronCreation())
			return err
		}},
		{"get", http.StatusOK, 3, func(client *Client) error {
			_, err := client.GetSchedule(t.Context(), "daily")
			return err
		}},
		{"pause", http.StatusOK, 3, func(client *Client) error {
			_, err := client.PauseSchedule(t.Context(), "daily")
			return err
		}},
		{"resume", http.StatusOK, 3, func(client *Client) error {
			_, err := client.ResumeSchedule(t.Context(), "daily")
			return err
		}},
		{"delete", http.StatusNoContent, 3, func(client *Client) error {
			return client.DeleteSchedule(t.Context(), "daily")
		}},
		{"update", http.StatusOK, 1, func(client *Client) error {
			_, err := client.UpdateSchedule(t.Context(), "daily", UpdateScheduleRequest{Interval: "1m"})
			return err
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := retryTestClient(t, RetryOptions{MaxRetries: 2, InitialBackoff: time.Millisecond, MaxBackoff: time.Millisecond})
			attempts := 0
			client.httpClient.Transport = definitionRoundTripper(func(*http.Request) (*http.Response, error) {
				attempts++
				switch attempts {
				case 1:
					return nil, syscall.ECONNRESET
				case 2:
					return definitionTestResponse(http.StatusServiceUnavailable, ""), nil
				}
				if test.success == http.StatusNoContent {
					return definitionTestResponse(test.success, ""), nil
				}
				return definitionTestResponse(test.success, scheduleReply("daily", cronReplyMembers)), nil
			})
			err := test.send(client)
			if attempts != test.wantAttempts {
				t.Fatalf("made %d attempts, want %d: %v", attempts, test.wantAttempts, err)
			}
			var failure *RequestError
			if test.wantAttempts > 1 && err != nil ||
				test.wantAttempts == 1 && (!errors.As(err, &failure) || !failure.OutcomeUnknown) {
				t.Fatalf("unexpected outcome after %d attempts: %v", attempts, err)
			}
		})
	}
}

func TestScheduleClientReportsRepeatedDeletion(t *testing.T) {
	client := retryTestClient(t, RetryOptions{MaxRetries: 2, InitialBackoff: time.Millisecond, MaxBackoff: time.Millisecond})
	attempts := 0
	client.httpClient.Transport = definitionRoundTripper(func(*http.Request) (*http.Response, error) {
		attempts++
		if attempts == 1 {
			return nil, syscall.ECONNRESET
		}
		return definitionTestResponse(http.StatusNotFound, `{"error":{"code":"not_found","message":"gone"}}`), nil
	})
	err := client.DeleteSchedule(t.Context(), "daily")
	var rejection *APIError
	var failure *RequestError
	if !errors.As(err, &rejection) || rejection.StatusCode != http.StatusNotFound ||
		!errors.As(err, &failure) || !failure.OutcomeUnknown || failure.Attempts != 2 {
		t.Fatalf("expected an uncertain not-found result, got %v", err)
	}
}

func TestScheduleClientPreservesRejectionCodes(t *testing.T) {
	for code, status := range map[string]int{
		"idempotency_conflict": 409, "schedule_limit_reached": 409, "schedule_expired": 409, "schedule_activated": 409,
		"schedule_changed": 409, "invalid_workflow_input": 422, "invalid_policy": 422,
	} {
		client := newDefinitionTestClient(t)
		client.httpClient.Transport = definitionRoundTripper(func(*http.Request) (*http.Response, error) {
			return definitionTestResponse(status, fmt.Sprintf(`{"error":{"code":%q,"message":"rejected"}}`, code)), nil
		})
		_, err := client.UpdateSchedule(t.Context(), "daily", UpdateScheduleRequest{Input: json.RawMessage("null")})
		var rejection *APIError
		var failure *RequestError
		if !errors.As(err, &rejection) || rejection.StatusCode != status || rejection.Code != code ||
			!errors.As(err, &failure) || failure.OutcomeUnknown {
			t.Errorf("%s: got %v", code, err)
		}
	}
}
