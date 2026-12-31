package workflowdefinition

import (
	"context"
	"errors"
	"testing"

	"github.com/vsinghania/el-capitan/internal/displayname"
	"github.com/vsinghania/el-capitan/internal/platform/jsonschema"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

func TestDisplayNameChangesRequestIdentityButNotContent(t *testing.T) {
	// The fingerprint comes from a registration made before display names existed.
	const fingerprint = "8e498280637ae7b92872b22a7420c6750cd6e9303249a435d6044e247ea1cbad"
	owner := tenant.TenantContext{TenantID: "test-owner"}
	repository := &recordingRepository{entries: make(map[string]RegisteredVersion)}
	service, err := NewService(Dependencies{
		Repository: repository,
		TaskDefinitions: validationTaskDefinitions{version: taskdefinition.Version{VersionSummary: taskdefinition.VersionSummary{
			ID: "exact-version", Owner: owner.TenantID, Name: "parse", Version: 1, Policy: taskpolicy.DefaultPolicy(),
		}}},
		ValidateSchema: func(ctx context.Context, document []byte) error {
			_, err := jsonschema.Validate(ctx, document)
			return err
		},
		NewID: func() string { return "test-id" },
	}, taskpolicy.DefaultPolicyLimits())
	if err != nil {
		t.Fatal(err)
	}
	label, err := displayname.Set("Analyze repository")
	if err != nil {
		t.Fatal(err)
	}
	register := func(key string, change displayname.Change) (VersionSummary, bool, error) {
		return service.Register(t.Context(), owner, RegisterRequest{
			Key: key, Name: "repo.flow", DisplayName: change,
			Spec: Spec{Nodes: []NodeSpec{workflowNode("root"), workflowNode("next", "root")}, Output: Mapping("null")},
		})
	}

	contents := make(map[string]bool)
	for key, change := range map[string]displayname.Change{"omitted": {}, "cleared": displayname.Clear(), "set": label} {
		version, created, err := register(key, change)
		if err != nil || !created {
			t.Fatalf("%s: %t, %v", key, created, err)
		}
		contents[version.ContentHash] = true
		if unchanged := repository.entries[key].Fingerprint == fingerprint; unchanged != (key == "omitted") {
			t.Fatalf("%s: fingerprint %s", key, repository.entries[key].Fingerprint)
		}
	}
	if len(contents) != 1 {
		t.Fatalf("display names changed the content hash: %v", contents)
	}
	if _, created, err := register("set", label); created || err != nil {
		t.Fatalf("matching repeat: %t, %v", created, err)
	}
	if _, _, err := register("set", displayname.Change{}); !errors.Is(err, ErrRegistrationConflict) {
		t.Fatalf("changed metadata did not conflict: %v", err)
	}
	for _, update := range []DefinitionUpdate{{Name: "repo.flow"}, {Name: "../flow", DisplayName: label}} {
		if _, err := service.UpdateDefinition(t.Context(), owner, update); !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("accepted %+v: %v", update, err)
		}
	}
}

type recordingRepository struct {
	IDefinitionRepository
	entries map[string]RegisteredVersion
}

func (repository *recordingRepository) FindRegistration(_ context.Context, _ tenant.TenantContext, key string) (RegisteredVersion, bool, error) {
	entry, found := repository.entries[key]
	return entry, found, nil
}

func (repository *recordingRepository) Register(_ context.Context, _ tenant.TenantContext, registration Registration) (VersionSummary, error) {
	summary := registration.Version.VersionSummary
	repository.entries[registration.Key] = RegisteredVersion{Summary: summary, Fingerprint: registration.Fingerprint}
	return summary, nil
}
