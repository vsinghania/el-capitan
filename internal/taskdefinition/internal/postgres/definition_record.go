package postgres

import (
	"time"

	"github.com/vsinghania/workflow-engine/internal/task"
	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
)

type definitionRecord struct {
	ID            string
	Name          string
	LatestVersion int64
}

func (definitionRecord) TableName() string { return "task_definitions" }

type versionRecord struct {
	ID                      string `gorm:"primaryKey"`
	TaskDefinitionID        string
	Version                 int64
	InputSchema             string `gorm:"type:json"`
	OutputSchema            string `gorm:"type:json"`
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
		ID:               record.ID,
		TaskDefinitionID: record.TaskDefinitionID,
		Name:             name,
		Version:          record.Version,
		ContentHash:      record.ContentHash,
		Policy: task.Policy{
			MaxAttempts:    record.MaxAttempts,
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
	}
}

func newVersionRecord(registration taskdefinition.Registration) versionRecord {
	version := registration.Version
	return versionRecord{
		ID:                      version.ID,
		InputSchema:             string(version.InputSchema),
		OutputSchema:            string(version.OutputSchema),
		MaxAttempts:             version.Policy.MaxAttempts,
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
