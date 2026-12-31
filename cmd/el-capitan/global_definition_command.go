package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"os"
	"time"

	"github.com/vsinghania/el-capitan/internal/displayname"
	"github.com/vsinghania/el-capitan/internal/platform/jsondocument"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

var (
	errInvalidDefinitionFile = errors.New("provide a valid task definition JSON file")
	errDisplayNameChange     = errors.New("provide either --display-name or --clear-display-name")
)

func manageGlobalDefinitions(ctx context.Context, command adminCommand, service taskdefinition.IService) (any, error) {
	owner := tenant.TenantContext{TenantID: tenant.SystemID}
	switch command.resource + " " + command.action {
	case "global-definition register":
		request, err := readDefinitionFile(command.file, command.idempotencyKey)
		if err != nil {
			return nil, err
		}
		version, created, err := service.Register(ctx, owner, request)
		return cliRegistration{cliVersion: versionOutput(version.VersionSummary), Created: created}, err
	case "global-definition list":
		page, err := service.ListDefinitions(ctx, owner, taskdefinition.DefinitionQuery{AfterName: command.after, Limit: command.limit})
		items := make([]cliDefinition, 0, len(page.Items))
		for _, definition := range page.Items {
			items = append(items, definitionOutput(definition))
		}
		return cliDefinitionPage{Items: items, NextAfterName: page.NextAfterName}, err
	case "global-definition update":
		change, err := command.displayNameChange()
		if err != nil {
			return nil, err
		}
		definition, err := service.UpdateDefinition(ctx, owner, taskdefinition.DefinitionUpdate{Name: command.name, DisplayName: change})
		return definitionOutput(definition), err
	case "global-definition versions":
		page, err := service.ListVersions(ctx, owner, taskdefinition.VersionQuery{Name: command.name, AfterVersion: command.afterVersion, Limit: command.limit})
		items := make([]cliVersion, 0, len(page.Items))
		for _, version := range page.Items {
			items = append(items, versionOutput(version))
		}
		return struct {
			Items            []cliVersion `json:"items"`
			NextAfterVersion int64        `json:"next_after_version,omitempty"`
		}{Items: items, NextAfterVersion: page.NextAfterVersion}, err
	case "global-definition get":
		version, err := service.GetVersion(ctx, owner, taskdefinition.VersionReference{Name: command.name, Version: command.version})
		return cliContract{
			cliVersion: versionOutput(version.VersionSummary), InputSchema: version.InputSchema, OutputSchema: version.OutputSchema,
			CheckpointSchema: version.CheckpointSchema,
			Suspension:       cliSuspensionSchemas{RequestSchema: version.SuspensionRequestSchema, ResumeInputSchema: version.ResumeInputSchema},
		}, err
	default:
		return installBuiltin(ctx, service)
	}
}

func installBuiltin(ctx context.Context, service taskdefinition.IService) (cliRegistration, error) {
	const versionNumber = 1
	displayName, err := displayname.Set("SHA-256 Digest")
	if err != nil {
		return cliRegistration{}, err
	}
	request := taskdefinition.RegisterRequest{
		Key: "builtin:data.sha256:1", Name: "data.sha256", DisplayName: displayName,
		InputSchema:  []byte(`{"type":"object","properties":{"value":{"type":"string"}},"required":["value"],"additionalProperties":false}`),
		OutputSchema: []byte(`{"type":"object","properties":{"sha256":{"type":"string","pattern":"^[0-9a-f]{64}$"}},"required":["sha256"],"additionalProperties":false}`),
		Policy: taskdefinition.PolicyOverrides{
			MaxAttempts: new(1), MaxSuspensions: new(10), AttemptTimeout: new(5 * time.Second),
			RetryBase: new(time.Second), RetryCap: new(time.Second),
		},
	}
	version, created, err := service.InstallGlobal(ctx, request, versionNumber)
	return cliRegistration{cliVersion: versionOutput(version.VersionSummary), Created: created}, err
}

func readDefinitionFile(path, key string) (taskdefinition.RegisterRequest, error) {
	const maximum = 5*taskdefinition.MaxSchemaBytes + 8*1024
	file, err := os.Open(path)
	if err != nil {
		return taskdefinition.RegisterRequest{}, errInvalidDefinitionFile
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, maximum+1))
	if err != nil || len(raw) > maximum {
		return taskdefinition.RegisterRequest{}, errInvalidDefinitionFile
	}
	if _, err := jsondocument.Decode(raw); err != nil {
		return taskdefinition.RegisterRequest{}, errInvalidDefinitionFile
	}
	var input cliDefinitionRequest
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		return taskdefinition.RegisterRequest{}, errInvalidDefinitionFile
	}
	policy, err := cliPolicy(input.DefaultExecutionPolicy)
	if err != nil {
		return taskdefinition.RegisterRequest{}, err
	}
	displayName, err := cliDisplayName(input.DisplayName)
	if err != nil {
		return taskdefinition.RegisterRequest{}, err
	}
	schemas := taskdefinition.InteractionSchemas{CheckpointSchema: input.CheckpointSchema}
	if input.Suspension != nil {
		schemas.SuspensionRequestSchema = input.Suspension.RequestSchema
		schemas.ResumeInputSchema = input.Suspension.ResumeInputSchema
	}
	return taskdefinition.RegisterRequest{
		InteractionSchemas: schemas,
		Key:                key, Name: input.Name, DisplayName: displayName, InputSchema: input.InputSchema, OutputSchema: input.OutputSchema, Policy: policy,
	}, nil
}

// cliDisplayName distinguishes an omitted member from null, which clears the name.
func cliDisplayName(member json.RawMessage) (displayname.Change, error) {
	if member == nil {
		return displayname.Change{}, nil
	}
	var name *string
	if err := json.Unmarshal(member, &name); err != nil {
		return displayname.Change{}, displayname.ErrInvalid
	}
	if name == nil {
		return displayname.Clear(), nil
	}
	return displayname.Set(*name)
}

func cliPolicy(input *cliPolicyOverrides) (taskdefinition.PolicyOverrides, error) {
	if input == nil {
		return taskdefinition.PolicyOverrides{}, nil
	}
	policy := taskdefinition.PolicyOverrides{MaxAttempts: input.MaxAttempts, MaxSuspensions: input.MaxSuspensions}
	for _, field := range []struct {
		milliseconds *int64
		duration     **time.Duration
	}{
		{input.AttemptTimeoutMS, &policy.AttemptTimeout},
		{input.TaskTimeoutMS, &policy.TaskTimeout},
		{input.RetryBaseMS, &policy.RetryBase},
		{input.RetryCapMS, &policy.RetryCap},
	} {
		if field.milliseconds == nil {
			continue
		}
		if *field.milliseconds < 0 || *field.milliseconds > math.MaxInt64/int64(time.Millisecond) {
			return taskdefinition.PolicyOverrides{}, taskpolicy.ErrInvalidPolicy
		}
		*field.duration = new(time.Duration(*field.milliseconds) * time.Millisecond)
	}
	return policy, nil
}

type cliVersion struct {
	Scope                  taskdefinition.Scope `json:"scope"`
	ID                     string               `json:"id"`
	TaskDefinitionID       string               `json:"task_definition_id"`
	Name                   string               `json:"name"`
	DisplayName            string               `json:"display_name,omitempty"`
	Version                int64                `json:"version"`
	ContentHash            string               `json:"content_hash"`
	DefaultExecutionPolicy cliExecutionPolicy   `json:"default_execution_policy"`
	CreatedAt              time.Time            `json:"created_at"`
}

type cliPolicyOverrides struct {
	MaxSuspensions   *int   `json:"max_suspensions,omitempty"`
	MaxAttempts      *int   `json:"max_attempts,omitempty"`
	AttemptTimeoutMS *int64 `json:"attempt_timeout_ms,omitempty"`
	TaskTimeoutMS    *int64 `json:"task_timeout_ms,omitempty"`
	RetryBaseMS      *int64 `json:"retry_base_ms,omitempty"`
	RetryCapMS       *int64 `json:"retry_cap_ms,omitempty"`
}

type cliSuspensionSchemas struct {
	RequestSchema     json.RawMessage `json:"request_schema,omitempty"`
	ResumeInputSchema json.RawMessage `json:"resume_input_schema,omitempty"`
}

type cliDefinitionRequest struct {
	CheckpointSchema       json.RawMessage       `json:"checkpoint_schema,omitempty"`
	Suspension             *cliSuspensionSchemas `json:"suspension,omitempty"`
	Name                   string                `json:"name"`
	DisplayName            json.RawMessage       `json:"display_name,omitempty"`
	InputSchema            json.RawMessage       `json:"input_schema"`
	OutputSchema           json.RawMessage       `json:"output_schema"`
	DefaultExecutionPolicy *cliPolicyOverrides   `json:"default_execution_policy,omitempty"`
}

type cliDefinition struct {
	Scope         taskdefinition.Scope `json:"scope"`
	ID            string               `json:"id"`
	Name          string               `json:"name"`
	DisplayName   string               `json:"display_name,omitempty"`
	LatestVersion int64                `json:"latest_version"`
}

func definitionOutput(definition taskdefinition.Definition) cliDefinition {
	return cliDefinition{
		Scope: taskdefinition.GlobalScope, ID: definition.ID, Name: definition.Name,
		DisplayName: definition.DisplayName, LatestVersion: definition.LatestVersion,
	}
}

type cliExecutionPolicy struct {
	MaxSuspensions   int    `json:"max_suspensions"`
	MaxAttempts      int    `json:"max_attempts"`
	AttemptTimeoutMS int64  `json:"attempt_timeout_ms"`
	TaskTimeoutMS    *int64 `json:"task_timeout_ms,omitempty"`
	RetryBaseMS      int64  `json:"retry_base_ms"`
	RetryCapMS       int64  `json:"retry_cap_ms"`
}

type cliDefinitionPage struct {
	Items         []cliDefinition `json:"items"`
	NextAfterName string          `json:"next_after_name"`
}

type cliRegistration struct {
	cliVersion
	Created bool `json:"created"`
}

type cliContract struct {
	cliVersion
	InputSchema      json.RawMessage      `json:"input_schema"`
	OutputSchema     json.RawMessage      `json:"output_schema"`
	CheckpointSchema json.RawMessage      `json:"checkpoint_schema,omitempty"`
	Suspension       cliSuspensionSchemas `json:"suspension,omitzero"`
}

func versionOutput(summary taskdefinition.VersionSummary) cliVersion {
	return cliVersion{
		ID: summary.ID, TaskDefinitionID: summary.TaskDefinitionID, Name: summary.Name, DisplayName: summary.DisplayName, Version: summary.Version,
		Scope: taskdefinition.GlobalScope, ContentHash: summary.ContentHash, CreatedAt: summary.CreatedAt,
		DefaultExecutionPolicy: cliExecutionPolicy{
			MaxAttempts: summary.Policy.MaxAttempts, MaxSuspensions: summary.Policy.MaxSuspensions, AttemptTimeoutMS: summary.Policy.AttemptTimeout.Milliseconds(),
			TaskTimeoutMS: summary.Policy.TaskTimeoutMilliseconds(),
			RetryBaseMS:   summary.Policy.RetryBase.Milliseconds(), RetryCapMS: summary.Policy.RetryCap.Milliseconds(),
		},
	}
}
