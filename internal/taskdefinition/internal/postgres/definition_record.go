package postgres

import (
	"time"

	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

type definitionRecord struct {
	ID            string
	Name          string
	DisplayName   *string
	LatestVersion int64
}

func (definitionRecord) TableName() string { return "task_definitions" }

func (record definitionRecord) definition(owner tenant.TenantID) taskdefinition.Definition {
	return taskdefinition.Definition{
		Owner: owner, ID: record.ID, Name: record.Name, DisplayName: record.labels().displayName, LatestVersion: record.LatestVersion,
	}
}

func (record definitionRecord) labels() definitionLabels {
	return newDefinitionLabels(record.Name, record.DisplayName)
}

// definitionLabels are the names that a version takes from its logical definition.
type definitionLabels struct {
	name        string
	displayName string
}

func newDefinitionLabels(name string, displayName *string) definitionLabels {
	labels := definitionLabels{name: name}
	if displayName != nil {
		labels.displayName = *displayName
	}
	return labels
}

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
	TaskTimeoutMS           *int64
	RetryBaseMS             int64
	RetryCapMS              int64
	ContentHash             string
	RegistrationKey         string
	RegistrationFingerprint string
	CreatedAt               time.Time `gorm:"default:clock_timestamp()"`
}

func (versionRecord) TableName() string { return "task_definition_versions" }

func (record versionRecord) summary(labels definitionLabels) taskdefinition.VersionSummary {
	var timeout time.Duration
	if record.TaskTimeoutMS != nil {
		timeout = time.Duration(*record.TaskTimeoutMS) * time.Millisecond
	}
	return taskdefinition.VersionSummary{
		Owner:            tenant.TenantID(record.TenantID),
		ID:               record.ID,
		TaskDefinitionID: record.TaskDefinitionID,
		Name:             labels.name,
		DisplayName:      labels.displayName,
		Version:          record.Version,
		ContentHash:      record.ContentHash,
		Policy: taskpolicy.Policy{
			MaxAttempts:    record.MaxAttempts,
			MaxSuspensions: record.MaxSuspensions,
			TaskTimeout:    timeout,
			AttemptTimeout: time.Duration(record.AttemptTimeoutMS) * time.Millisecond,
			RetryBase:      time.Duration(record.RetryBaseMS) * time.Millisecond,
			RetryCap:       time.Duration(record.RetryCapMS) * time.Millisecond,
		},
		CreatedAt: record.CreatedAt.UTC(),
	}
}

func (record versionRecord) contract(labels definitionLabels) taskdefinition.Version {
	return taskdefinition.Version{
		VersionSummary: record.summary(labels),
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
		TaskTimeoutMS:           version.Policy.TaskTimeoutMilliseconds(),
		AttemptTimeoutMS:        version.Policy.AttemptTimeout.Milliseconds(),
		RetryBaseMS:             version.Policy.RetryBase.Milliseconds(),
		RetryCapMS:              version.Policy.RetryCap.Milliseconds(),
		ContentHash:             version.ContentHash,
		RegistrationKey:         registration.Key,
		RegistrationFingerprint: registration.Fingerprint,
	}
}

type versionView struct {
	Record      versionRecord `gorm:"embedded"`
	Name        string
	DisplayName *string
}

func (view versionView) contract() taskdefinition.Version {
	return view.Record.contract(view.labels())
}

func (view versionView) summary() taskdefinition.VersionSummary {
	return view.Record.summary(view.labels())
}

func (view versionView) labels() definitionLabels {
	return newDefinitionLabels(view.Name, view.DisplayName)
}
