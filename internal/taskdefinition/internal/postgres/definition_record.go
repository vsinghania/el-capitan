package postgres

import (
	"time"

	"github.com/vsinghania/workflow-engine/internal/task/taskpolicy"
	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
	"github.com/vsinghania/workflow-engine/internal/tenant"
)

type definitionRecord struct {
	ID            string
	Name          string
	LatestVersion int64
}

func (definitionRecord) TableName() string { return "task_definitions" }

type versionRecord struct {
	TenantID                string
	ID                      string `gorm:"primaryKey"`
	TaskDefinitionID        string
	Version                 int64
	InputSchema             string `gorm:"type:json"`
	OutputSchema            string `gorm:"type:json"`
	CheckpointSchema        []byte
	SuspensionRequestSchema []byte
	ResumeInputSchema       []byte
	MaxSuspensions          int
	MaxAttempts             int
	AttemptTimeoutMS        int64
	RetryBaseMS             int64
	RetryCapMS              int64
	ContentHash             string
	RegistrationKey         string
	RegistrationFingerprint string
	CreatedAt               time.Time `gorm:"default:clock_timestamp()"`
}

func (versionRecord) TableName() string { return "task_definition_versions" }

func (record versionRecord) summary(name string) taskdefinition.VersionSummary {
	return taskdefinition.VersionSummary{
		Owner:            tenant.TenantID(record.TenantID),
		ID:               record.ID,
		TaskDefinitionID: record.TaskDefinitionID,
		Name:             name,
		Version:          record.Version,
		ContentHash:      record.ContentHash,
		Policy: taskpolicy.Policy{
			MaxAttempts:    record.MaxAttempts,
			MaxSuspensions: record.MaxSuspensions,
			AttemptTimeout: time.Duration(record.AttemptTimeoutMS) * time.Millisecond,
			RetryBase:      time.Duration(record.RetryBaseMS) * time.Millisecond,
			RetryCap:       time.Duration(record.RetryCapMS) * time.Millisecond,
		},
		CreatedAt: record.CreatedAt.UTC(),
	}
}

func (record versionRecord) contract(name string) taskdefinition.Version {
	return taskdefinition.Version{
		VersionSummary: record.summary(name),
		InputSchema:    []byte(record.InputSchema),
		OutputSchema:   []byte(record.OutputSchema),
		InteractionSchemas: taskdefinition.InteractionSchemas{
			CheckpointSchema: record.CheckpointSchema, SuspensionRequestSchema: record.SuspensionRequestSchema,
			ResumeInputSchema: record.ResumeInputSchema,
		},
	}
}

func newVersionRecord(owner tenant.TenantID, registration taskdefinition.Registration) versionRecord {
	version := registration.Version
	return versionRecord{
		TenantID:         string(owner),
		ID:               version.ID,
		InputSchema:      string(version.InputSchema),
		OutputSchema:     string(version.OutputSchema),
		CheckpointSchema: version.CheckpointSchema, SuspensionRequestSchema: version.SuspensionRequestSchema,
		ResumeInputSchema:       version.ResumeInputSchema,
		MaxAttempts:             version.Policy.MaxAttempts,
		MaxSuspensions:          version.Policy.MaxSuspensions,
		AttemptTimeoutMS:        version.Policy.AttemptTimeout.Milliseconds(),
		RetryBaseMS:             version.Policy.RetryBase.Milliseconds(),
		RetryCapMS:              version.Policy.RetryCap.Milliseconds(),
		ContentHash:             version.ContentHash,
		RegistrationKey:         registration.Key,
		RegistrationFingerprint: registration.Fingerprint,
	}
}

type versionView struct {
	Record versionRecord `gorm:"embedded"`
	Name   string
}
