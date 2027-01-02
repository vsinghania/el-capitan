package schedules

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"time"

	httpjson "encoding/json/v2"
	"github.com/vsinghania/el-capitan/internal/schedule"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
)

const maxBodyBytes = workflowrun.MaxInputBytes + 64<<10

var (
	errMediaType       = errors.New("unsupported schedule request media type")
	errTooLarge        = errors.New("schedule request exceeded its size limit")
	errInvalidDuration = errors.New("invalid schedule duration")
)

// scheduleBody is shared by create and update. Nil means the member was omitted.
type scheduleBody struct {
	Name           *string                 `json:"name"`
	Definition     *definitionReference    `json:"definition"`
	Input          json.RawMessage         `json:"input"`
	Type           *schedule.Type          `json:"type"`
	CronExpression *string                 `json:"cron_expression"`
	Timezone       *string                 `json:"timezone"`
	OverlapPolicy  *schedule.OverlapPolicy `json:"overlap_policy"`
	MisfirePolicy  *schedule.MisfirePolicy `json:"misfire_policy"`
	Interval       *string                 `json:"interval"`
	InitialDelay   *string                 `json:"initial_delay"`
	RunAt          *time.Time              `json:"run_at"`
	Delay          *string                 `json:"delay"`
	StartsAt       *time.Time              `json:"starts_at"`
	EndsAt         *time.Time              `json:"ends_at"`
	supplied       map[string]json.RawMessage
}

// definitionReference selects the latest version when Version is omitted.
type definitionReference struct {
	Name    string `json:"name"`
	Version *int64 `json:"version,omitempty"`
}

func decodeCreate(writer http.ResponseWriter, request *http.Request) (schedule.CreateRequest, error) {
	keys := request.Header.Values("Idempotency-Key")
	if len(keys) != 1 {
		return schedule.CreateRequest{}, schedule.ErrInvalidRequest
	}
	body, err := decodeBody(writer, request)
	if err != nil {
		return schedule.CreateRequest{}, err
	}
	if body.Name == nil || body.Definition == nil || body.Type == nil || len(body.Input) == 0 {
		return schedule.CreateRequest{}, schedule.ErrInvalidRequest
	}
	if *body.Type == schedule.TypeOnce && (body.has("starts_at") || body.has("ends_at")) {
		// The core cannot tell a null boundary from an omitted one.
		return schedule.CreateRequest{}, schedule.ErrInvalidRequest
	}
	definition, err := body.Definition.reference()
	if err != nil {
		return schedule.CreateRequest{}, err
	}
	timing, err := body.timing()
	if err != nil {
		return schedule.CreateRequest{}, err
	}
	return schedule.CreateRequest{
		Key:        keys[0],
		Name:       *body.Name,
		Definition: definition,
		Input:      body.Input,
		Type:       *body.Type,
		Timing:     timing,
		StartsAt:   body.StartsAt,
		EndsAt:     body.EndsAt,
	}, nil
}

func decodeUpdate(writer http.ResponseWriter, request *http.Request) (schedule.Update, error) {
	body, err := decodeBody(writer, request)
	if err != nil {
		return schedule.Update{}, err
	}
	if len(body.supplied) == 0 || body.Type != nil {
		return schedule.Update{}, schedule.ErrInvalidRequest
	}
	timing, err := body.timing()
	if err != nil {
		return schedule.Update{}, err
	}
	update := schedule.Update{
		Name:     body.Name,
		Input:    body.Input,
		Timing:   timing,
		StartsAt: schedule.Boundary{Supplied: body.has("starts_at"), Time: body.StartsAt},
		EndsAt:   schedule.Boundary{Supplied: body.has("ends_at"), Time: body.EndsAt},
	}
	if body.Definition != nil {
		definition, err := body.Definition.reference()
		if err != nil {
			return schedule.Update{}, err
		}
		update.Definition = &definition
	}
	return update, nil
}

func decodeBody(writer http.ResponseWriter, request *http.Request) (scheduleBody, error) {
	if request.URL.RawQuery != "" {
		return scheduleBody{}, schedule.ErrInvalidRequest
	}
	mediaType, _, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return scheduleBody{}, errMediaType
	}
	raw, err := io.ReadAll(http.MaxBytesReader(writer, request.Body, maxBodyBytes))
	if err != nil {
		var limit *http.MaxBytesError
		if errors.As(err, &limit) {
			return scheduleBody{}, errTooLarge
		}
		return scheduleBody{}, schedule.ErrInvalidRequest
	}
	var body scheduleBody
	if err := httpjson.Unmarshal(raw, &body, httpjson.RejectUnknownMembers(true)); err != nil {
		return scheduleBody{}, schedule.ErrInvalidRequest
	}
	if err := httpjson.Unmarshal(raw, &body.supplied); err != nil {
		return scheduleBody{}, schedule.ErrInvalidRequest
	}
	return body, body.rejectNulls()
}

// rejectNulls keeps null from meaning omitted. It is a legal input document
// and clears a window boundary.
func (body scheduleBody) rejectNulls() error {
	for member, value := range body.supplied {
		nullable := member == "input" || member == "starts_at" || member == "ends_at"
		if !nullable && bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			return schedule.ErrInvalidRequest
		}
	}
	return nil
}

func (body scheduleBody) has(member string) bool {
	_, supplied := body.supplied[member]
	return supplied
}

func (body scheduleBody) timing() (schedule.Timing, error) {
	interval, err := parseDuration(body.Interval)
	if err != nil {
		return schedule.Timing{}, err
	}
	initialDelay, err := parseDuration(body.InitialDelay)
	if err != nil {
		return schedule.Timing{}, err
	}
	delay, err := parseDuration(body.Delay)
	if err != nil {
		return schedule.Timing{}, err
	}
	return schedule.Timing{
		CronExpression: body.CronExpression,
		Timezone:       body.Timezone,
		Overlap:        body.OverlapPolicy,
		Misfire:        body.MisfirePolicy,
		Interval:       interval,
		InitialDelay:   initialDelay,
		RunAt:          body.RunAt,
		Delay:          delay,
	}, nil
}

func (definition definitionReference) reference() (workflowrun.DefinitionReference, error) {
	if definition.Name == "" || definition.Version != nil && *definition.Version < 1 {
		return workflowrun.DefinitionReference{}, schedule.ErrInvalidRequest
	}
	reference := workflowrun.DefinitionReference{Name: definition.Name, Version: workflowrun.LatestVersion}
	if definition.Version != nil {
		reference.Version = *definition.Version
	}
	return reference, nil
}

func parseDuration(value *string) (*time.Duration, error) {
	if value == nil {
		return nil, nil
	}
	duration, err := time.ParseDuration(*value)
	if err != nil {
		return nil, errInvalidDuration
	}
	return &duration, nil
}

func parsePage(request *http.Request) (schedule.Query, error) {
	parameters, err := url.ParseQuery(request.URL.RawQuery)
	if err != nil {
		return schedule.Query{}, schedule.ErrInvalidRequest
	}
	for key, values := range parameters {
		if key != "limit" && key != "after_id" || len(values) != 1 || values[0] == "" {
			return schedule.Query{}, schedule.ErrInvalidRequest
		}
	}
	query := schedule.Query{AfterID: parameters.Get("after_id")}
	if !parameters.Has("limit") {
		return query, nil
	}
	limit, err := strconv.ParseUint(parameters.Get("limit"), 10, strconv.IntSize-1)
	if err != nil || limit == 0 {
		return schedule.Query{}, schedule.ErrInvalidRequest
	}
	query.Limit = int(limit)
	return query, nil
}
