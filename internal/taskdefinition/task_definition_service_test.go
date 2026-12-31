package taskdefinition

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/displayname"
	"github.com/vsinghania/el-capitan/internal/platform/jsonschema"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

func TestRegistrationIdentityValidation(t *testing.T) {
	for _, name := range []string{"repo.parse", "Repo.Parse_2-beta", strings.Repeat("a", 128)} {
		if !validName(name) {
			t.Errorf("rejected task name %q", name)
		}
	}
	for _, name := range []string{"", "-repo", "a/parse", "a%20", "café", "x.v1", "x.V0", strings.Repeat("a", 129)} {
		if validName(name) {
			t.Errorf("accepted invalid task name %q", name)
		}
	}
	service := definitionTestService(t, &registrationStore{})
	for _, key := range []string{"", "two words", "a\tb", "clé", strings.Repeat("a", 129)} {
		request := definitionRequest()
		request.Key = key
		if _, _, err := service.Register(t.Context(), tenant.TenantContext{TenantID: "test-owner"}, request); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("accepted invalid key %q: %v", key, err)
		}
	}
	request := definitionRequest()
	request.Key = strings.Repeat("!", 128)
	if _, created, err := service.Register(t.Context(), tenant.TenantContext{TenantID: "test-owner"}, request); err != nil || !created {
		t.Fatalf("rejected valid key: created=%v, err=%v", created, err)
	}
}

func TestRegistrationValidatesSchemasAndResolvedPolicy(t *testing.T) {
	for _, test := range []struct {
		name   string
		input  string
		output string
		policy PolicyOverrides
		err    error
	}{
		{name: "missing input", output: "true", err: ErrInvalidSchema},
		{name: "wrong dialect", input: `{"$schema":"http://json-schema.org/draft-07/schema#"}`, output: "true", err: ErrInvalidSchema},
		{name: "invalid keyword", input: `{"type":"unknown"}`, output: "{}", err: ErrInvalidSchema},
		{name: "external output", input: "true", output: `{"$ref":"https://example.invalid/schema"}`, err: ErrInvalidSchema},
		{name: "duplicate keys", input: `{"const":1,"const":2}`, output: "false", err: ErrInvalidSchema},
		{name: "too large", input: "true", output: strings.Repeat(" ", MaxSchemaBytes) + "true", err: ErrSchemaTooLarge},
		{name: "zero", input: "true", output: "false", policy: PolicyOverrides{MaxAttempts: new(0)}, err: taskpolicy.ErrInvalidPolicy},
		{name: "attempt limit", input: "true", output: "false", policy: PolicyOverrides{MaxAttempts: new(11)}, err: taskpolicy.ErrInvalidPolicy},
		{name: "timeout limit", input: "true", output: "false", policy: PolicyOverrides{AttemptTimeout: new(2 * time.Hour)}, err: taskpolicy.ErrInvalidPolicy},
		{name: "retry ordering", input: "true", output: "false", policy: PolicyOverrides{RetryCap: new(time.Millisecond)}, err: taskpolicy.ErrInvalidPolicy},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := &registrationStore{}
			service := definitionTestService(t, store)
			request := definitionRequest()
			request.InputSchema, request.OutputSchema = []byte(test.input), []byte(test.output)
			request.Policy = test.policy
			if _, _, err := service.Register(t.Context(), tenant.TenantContext{TenantID: "test-owner"}, request); !errors.Is(err, test.err) || len(store.entries) != 0 {
				t.Fatalf("expected %v before persistence, got %v (%d writes)", test.err, err, len(store.entries))
			}
		})
	}
	service := definitionTestService(t, &registrationStore{})
	request := definitionRequest()
	request.Policy = PolicyOverrides{RetryBase: new(2 * time.Second)}
	version, _, err := service.Register(t.Context(), tenant.TenantContext{TenantID: "test-owner"}, request)
	expected := taskpolicy.DefaultPolicy()
	expected.RetryBase = 2 * time.Second
	if err != nil || version.Policy != expected {
		t.Fatalf("partially specified policy resolved incorrectly: %+v, %v", version.Policy, err)
	}
}

func TestRequestFingerprintAndContentHash(t *testing.T) {
	store := &registrationStore{}
	service := definitionTestService(t, store)
	first := definitionRequest()
	version, created, err := service.Register(t.Context(), tenant.TenantContext{TenantID: "test-owner"}, first)
	if err != nil || !created || len(version.ContentHash) != 64 {
		t.Fatalf("initial registration: %+v, %t, %v", version, created, err)
	}
	formatted := first
	formatted.InputSchema = []byte(`{ "const": 9223372036854775807 , "type":"integer" }`)
	replay, created, err := service.Register(t.Context(), tenant.TenantContext{TenantID: "test-owner"}, formatted)
	if err != nil || created || replay.ContentHash != version.ContentHash || replay.ID != version.ID {
		t.Fatalf("canonical registration did not replay: %+v, %t, %v", replay, created, err)
	}
	if !strings.Contains(string(replay.InputSchema), "9223372036854775807") {
		t.Fatal("canonical schema lost numeric precision")
	}
	formatted.Policy.MaxAttempts = new(taskpolicy.DefaultPolicy().MaxAttempts)
	if _, _, err := service.Register(t.Context(), tenant.TenantContext{TenantID: "test-owner"}, formatted); !errors.Is(err, ErrRegistrationConflict) {
		t.Fatalf("explicit policy default changed request identity: %v", err)
	}
	formatted.Key = "new-key"
	sameContent, _, err := service.Register(t.Context(), tenant.TenantContext{TenantID: "test-owner"}, formatted)
	if err != nil || sameContent.ContentHash != version.ContentHash {
		t.Fatalf("same effective contract changed content hash: %+v, %v", sameContent, err)
	}
	for _, request := range []RegisterRequest{
		{Key: "number-token", Name: first.Name, InputSchema: []byte(`{"type":"integer","const":9223372036854775807.0}`), OutputSchema: first.OutputSchema},
		{Key: "next-number", Name: first.Name, InputSchema: []byte(`{"type":"integer","const":9223372036854775806}`), OutputSchema: first.OutputSchema},
		{Key: "different-name", Name: "other.name", InputSchema: first.InputSchema, OutputSchema: first.OutputSchema},
		{Key: "different-output", Name: first.Name, InputSchema: first.InputSchema, OutputSchema: []byte("false")},
		{Key: "different-policy", Name: first.Name, InputSchema: first.InputSchema, OutputSchema: first.OutputSchema, Policy: PolicyOverrides{MaxAttempts: new(2)}},
	} {
		changed, _, err := service.Register(t.Context(), tenant.TenantContext{TenantID: "test-owner"}, request)
		if err != nil || changed.ContentHash == version.ContentHash {
			t.Errorf("%s did not affect content hash: %+v, %v", request.Key, changed, err)
		}
	}
	formatted.Key = first.Key
	formatted.Policy = PolicyOverrides{}
	formatted.InputSchema = []byte(`{"type":"integer","const":9223372036854775807.0}`)
	if _, _, err := service.Register(t.Context(), tenant.TenantContext{TenantID: "test-owner"}, formatted); !errors.Is(err, ErrRegistrationConflict) {
		t.Fatalf("number token change did not conflict: %v", err)
	}
}

func TestDisplayNameChangesRequestIdentityButNotContent(t *testing.T) {
	// Both hashes come from a registration made before display names existed.
	const (
		contentHash = "e7b02e94cfb50afadb1eaa3cd05e72d24cf62f1ce94b4cc3e85cae3929dd4d4e"
		fingerprint = "f6040f939c7ea099211562d7335b9c90a9959ca96d6b6b5c06060ec60b230d16"
	)
	owner := tenant.TenantContext{TenantID: "test-owner"}
	label, err := displayname.Set("Parse repository")
	if err != nil {
		t.Fatal(err)
	}
	store := &registrationStore{}
	service := definitionTestService(t, store)
	for key, change := range map[string]displayname.Change{"omitted": {}, "cleared": displayname.Clear(), "set": label} {
		request := definitionRequest()
		request.Key, request.DisplayName = key, change
		version, created, err := service.Register(t.Context(), owner, request)
		if err != nil || !created || version.ContentHash != contentHash {
			t.Fatalf("%s: %+v, %t, %v", key, version, created, err)
		}
		if unchanged := store.entries[key].Fingerprint == fingerprint; unchanged != (key == "omitted") {
			t.Fatalf("%s: fingerprint %s", key, store.entries[key].Fingerprint)
		}
	}
	for _, test := range []struct {
		key    string
		change displayname.Change
		want   error
	}{
		{"omitted", displayname.Change{}, nil},
		{"set", label, nil},
		{"omitted", displayname.Clear(), ErrRegistrationConflict},
		{"cleared", displayname.Change{}, ErrRegistrationConflict},
		{"set", displayname.Clear(), ErrRegistrationConflict},
	} {
		request := definitionRequest()
		request.Key, request.DisplayName = test.key, test.change
		if _, created, err := service.Register(t.Context(), owner, request); created || !errors.Is(err, test.want) {
			t.Fatalf("repeat of %s: created=%t, %v, want %v", test.key, created, err, test.want)
		}
	}
}

func TestDefinitionUpdateRequiresAChange(t *testing.T) {
	service := definitionTestService(t, &registrationStore{})
	owner := tenant.TenantContext{TenantID: "test-owner"}
	for _, update := range []DefinitionUpdate{
		{Name: "repo.parse"},
		{Name: "../repo", DisplayName: displayname.Clear()},
	} {
		if _, err := service.UpdateDefinition(t.Context(), owner, update); !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("accepted %+v: %v", update, err)
		}
	}
}

func TestRegistrationPersistsCanonicalSchemaIndependentOfRequestBuffer(t *testing.T) {
	store := &registrationStore{}
	service := definitionTestService(t, store)
	request := definitionRequest()
	first, _, err := service.Register(t.Context(), tenant.TenantContext{TenantID: "test-owner"}, request)
	if err != nil {
		t.Fatal(err)
	}
	request.InputSchema[0] = '['
	second := definitionRequest()
	second.Key = "second"
	second.InputSchema = []byte("false")
	if _, _, err := service.Register(t.Context(), tenant.TenantContext{TenantID: "test-owner"}, second); err != nil {
		t.Fatal(err)
	}
	original, _, err := service.Register(t.Context(), tenant.TenantContext{TenantID: "test-owner"}, definitionRequest())
	if err != nil || string(original.InputSchema) != string(first.InputSchema) || original.ContentHash != first.ContentHash {
		t.Fatalf("original version changed: %+v, %v", original, err)
	}
}

func definitionRequest() RegisterRequest {
	return RegisterRequest{
		Key: "key", Name: "repo.parse",
		InputSchema: []byte(`{"type":"integer","const":9223372036854775807}`), OutputSchema: []byte("true"),
	}
}

func definitionTestService(t *testing.T, store *registrationStore) IService {
	t.Helper()
	service, err := NewService(Dependencies{
		Repository: store,
		NewID:      func() string { return "test-id" },
		ValidateSchema: func(ctx context.Context, schema []byte) error {
			_, err := jsonschema.Validate(ctx, schema)
			if errors.Is(err, jsonschema.ErrInvalidSchema) {
				return ErrInvalidSchema
			}
			return err
		},
	}, Options{Defaults: taskpolicy.DefaultPolicy(), Limits: taskpolicy.DefaultPolicyLimits()})
	if err != nil {
		t.Fatal(err)
	}
	return service
}

type registrationStore struct {
	IDefinitionRepository
	entries map[string]RegisteredVersion
}

func (store *registrationStore) FindRegistration(_ context.Context, _ tenant.TenantContext, key string) (RegisteredVersion, bool, error) {
	entry, found := store.entries[key]
	return entry, found, nil
}

func (store *registrationStore) Register(_ context.Context, _ tenant.TenantContext, registration Registration) (Version, error) {
	if store.entries == nil {
		store.entries = make(map[string]RegisteredVersion)
	}
	store.entries[registration.Key] = RegisteredVersion{Version: registration.Version, Fingerprint: registration.Fingerprint}
	return registration.Version, nil
}
