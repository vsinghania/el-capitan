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

	"github.com/vsinghania/workflow-engine"
	"github.com/vsinghania/workflow-engine/internal/platform/jsondocument"
	"github.com/vsinghania/workflow-engine/internal/task/taskpolicy"
	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
	"github.com/vsinghania/workflow-engine/internal/tenant"
	"github.com/vsinghania/workflow-engine/stdlib"
)

var errInvalidDefinitionFile = errors.New("provide a valid task definition JSON file")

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
		items := make([]workflow.TaskDefinition, 0, len(page.Items))
		for _, definition := range page.Items {
			items = append(items, workflow.TaskDefinition{ID: definition.ID, Name: definition.Name, LatestVersion: definition.LatestVersion, Scope: workflow.GlobalScope})
		}
		return workflow.TaskDefinitionPage{Items: items, NextAfterName: page.NextAfterName}, err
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
			Suspension:       workflow.SuspensionSchemas{RequestSchema: version.SuspensionRequestSchema, ResumeInputSchema: version.ResumeInputSchema},
		}, err
	default:
		return installBuiltin(ctx, service)
	}
}

func installBuiltin(ctx context.Context, service taskdefinition.IService) (cliRegistration, error) {
	manifest := stdlib.SHA256Manifest()
	policy := manifest.DefaultExecutionPolicy
	overrides, err := cliPolicy(&workflow.TaskDefinitionPolicyOverrides{
		MaxAttempts: &policy.MaxAttempts, AttemptTimeoutMS: &policy.AttemptTimeoutMS,
		RetryBaseMS: &policy.RetryBaseMS, RetryCapMS: &policy.RetryCapMS, MaxSuspensions: &policy.MaxSuspensions,
	})
	if err != nil {
		return cliRegistration{}, err
	}
	request := taskdefinition.RegisterRequest{
		Key: "builtin:data.sha256:1", Name: manifest.Name,
		InputSchema: manifest.InputSchema, OutputSchema: manifest.OutputSchema, Policy: overrides,
	}
	version, created, err := service.InstallGlobal(ctx, request, manifest.Version)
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
	var input workflow.RegisterTaskDefinitionRequest
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		return taskdefinition.RegisterRequest{}, errInvalidDefinitionFile
	}
	policy, err := cliPolicy(input.DefaultExecutionPolicy)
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
		Key:                key, Name: input.Name, InputSchema: input.InputSchema, OutputSchema: input.OutputSchema, Policy: policy,
	}, nil
}

func cliPolicy(input *workflow.TaskDefinitionPolicyOverrides) (taskdefinition.PolicyOverrides, error) {
	if input == nil {
		return taskdefinition.PolicyOverrides{}, nil
	}
	policy := taskdefinition.PolicyOverrides{MaxAttempts: input.MaxAttempts, MaxSuspensions: input.MaxSuspensions}
	for _, field := range []struct {
		milliseconds *int64
		duration     **time.Duration
	}{
		{input.AttemptTimeoutMS, &policy.AttemptTimeout},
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

type cliVersion = workflow.TaskDefinitionVersionSummary

type cliRegistration struct {
	cliVersion
	Created bool `json:"created"`
}

type cliContract struct {
	cliVersion
	InputSchema      json.RawMessage            `json:"input_schema"`
	OutputSchema     json.RawMessage            `json:"output_schema"`
	CheckpointSchema json.RawMessage            `json:"checkpoint_schema,omitempty"`
	Suspension       workflow.SuspensionSchemas `json:"suspension,omitzero"`
}

func versionOutput(summary taskdefinition.VersionSummary) cliVersion {
	return cliVersion{
		ID: summary.ID, TaskDefinitionID: summary.TaskDefinitionID, Name: summary.Name, Version: summary.Version,
		Scope: workflow.GlobalScope, ContentHash: summary.ContentHash, CreatedAt: summary.CreatedAt,
		DefaultExecutionPolicy: workflow.TaskDefinitionPolicy{
			MaxAttempts: summary.Policy.MaxAttempts, MaxSuspensions: summary.Policy.MaxSuspensions, AttemptTimeoutMS: summary.Policy.AttemptTimeout.Milliseconds(),
			RetryBaseMS: summary.Policy.RetryBase.Milliseconds(), RetryCapMS: summary.Policy.RetryCap.Milliseconds(),
		},
	}
}
