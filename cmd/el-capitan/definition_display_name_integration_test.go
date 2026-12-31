//go:build integration

package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/vsinghania/el-capitan/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/sdk/go"
)

// labelledVersion is the common part of task and workflow versions.
type labelledVersion struct {
	ID          string
	DisplayName string
	Version     int64
	ContentHash string
	Created     bool
}

// definitionKind runs the same display name scenario for both registries.
type definitionKind struct {
	name     string
	path     string
	register func(client *elcapitan.Client, name, key string, change elcapitan.DisplayNameChange) (labelledVersion, error)
	update   func(client *elcapitan.Client, name string, change elcapitan.DisplayNameChange) (string, int64, error)
	// labels reads the display name from the list, every version and an exact read.
	labels func(client *elcapitan.Client, name string) (labels []string, versions int, err error)
}

func definitionKinds(t *testing.T) []definitionKind {
	t.Helper()
	ctx := t.Context()
	task := definitionKind{
		name: "task", path: "/v1/task-definitions",
		register: func(client *elcapitan.Client, name, key string, change elcapitan.DisplayNameChange) (labelledVersion, error) {
			version, created, err := client.RegisterTaskDefinition(ctx, elcapitan.RegisterTaskDefinitionRequest{
				IdempotencyKey: key, Name: name, DisplayName: change, InputSchema: json.RawMessage("true"), OutputSchema: json.RawMessage("true"),
			})
			return labelledVersion{version.ID, version.DisplayName, version.Version, version.ContentHash, created}, err
		},
		update: func(client *elcapitan.Client, name string, change elcapitan.DisplayNameChange) (string, int64, error) {
			definition, err := client.UpdateTaskDefinition(ctx, name, elcapitan.UpdateTaskDefinitionRequest{DisplayName: change})
			return definition.DisplayName, definition.LatestVersion, err
		},
		labels: func(client *elcapitan.Client, name string) ([]string, int, error) {
			page, err := client.ListTaskDefinitions(ctx, elcapitan.ListTaskDefinitionsOptions{})
			if err != nil {
				return nil, 0, err
			}
			var labels []string
			for _, item := range page.Items {
				if item.Name == name {
					labels = append(labels, item.DisplayName)
				}
			}
			versions, err := client.ListTaskDefinitionVersions(ctx, name, elcapitan.ListTaskDefinitionVersionsOptions{})
			if err != nil {
				return nil, 0, err
			}
			for _, item := range versions.Items {
				labels = append(labels, item.DisplayName)
			}
			exact, err := client.GetTaskDefinitionVersion(ctx, name, 1, elcapitan.GetTaskDefinitionVersionOptions{})
			return append(labels, exact.DisplayName), len(versions.Items), err
		},
	}
	workflow := definitionKind{
		name: "workflow", path: "/v1/workflow-definitions",
		register: func(client *elcapitan.Client, name, key string, change elcapitan.DisplayNameChange) (labelledVersion, error) {
			version, created, err := client.RegisterWorkflowDefinition(ctx, elcapitan.RegisterWorkflowDefinitionRequest{
				IdempotencyKey: key, Name: name, DisplayName: change, Output: json.RawMessage("null"),
				Nodes: []elcapitan.WorkflowNode{{
					Key: "step", Kind: elcapitan.WorkflowTaskNode, Input: json.RawMessage("null"),
					Definition: elcapitan.DefinitionReference{Name: "shared.step", Version: 1},
				}},
			})
			return labelledVersion{version.ID, version.DisplayName, version.Version, version.ContentHash, created}, err
		},
		update: func(client *elcapitan.Client, name string, change elcapitan.DisplayNameChange) (string, int64, error) {
			definition, err := client.UpdateWorkflowDefinition(ctx, name, elcapitan.UpdateWorkflowDefinitionRequest{DisplayName: change})
			return definition.DisplayName, definition.LatestVersion, err
		},
		labels: func(client *elcapitan.Client, name string) ([]string, int, error) {
			page, err := client.ListWorkflowDefinitions(ctx, elcapitan.ListWorkflowDefinitionsOptions{})
			if err != nil {
				return nil, 0, err
			}
			var labels []string
			for _, item := range page.Items {
				if item.Name == name {
					labels = append(labels, item.DisplayName)
				}
			}
			versions, err := client.ListWorkflowDefinitionVersions(ctx, name, elcapitan.ListWorkflowDefinitionVersionsOptions{})
			if err != nil {
				return nil, 0, err
			}
			for _, item := range versions.Items {
				labels = append(labels, item.DisplayName)
			}
			exact, err := client.GetWorkflowDefinitionVersion(ctx, name, 1)
			return append(labels, exact.DisplayName), len(versions.Items), err
		},
	}
	return []definitionKind{task, workflow}
}

func TestDefinitionDisplayNamesAcrossRegistrationAndUpdates(t *testing.T) {
	database, _ := postgrestest.New(t, true)
	server := registryTestServer(t, database)
	client := registryTestClient(t, server.URL, newIntegrationActor(t, database, "label-owner").key)
	otherKey := newIntegrationActor(t, database, "label-other").key
	other := registryTestClient(t, server.URL, otherKey)
	kinds := definitionKinds(t)
	if _, err := kinds[0].register(client, "shared.step", "shared-step", elcapitan.DisplayNameChange{}); err != nil {
		t.Fatal(err)
	}
	keep := elcapitan.DisplayNameChange{}
	set := elcapitan.SetDisplayName

	for _, kind := range kinds {
		t.Run(kind.name, func(t *testing.T) {
			const name = "repo.labelled"
			expect := func(want string, versions int) {
				t.Helper()
				labels, count, err := kind.labels(client, name)
				if err != nil || count != versions || len(labels) != versions+2 {
					t.Fatalf("read %d versions with labels %q: %v", count, labels, err)
				}
				for _, label := range labels {
					if label != want {
						t.Fatalf("labels = %q, want %q everywhere", labels, want)
					}
				}
			}
			register := func(key string, change elcapitan.DisplayNameChange, version int64, want string) labelledVersion {
				t.Helper()
				registered, err := kind.register(client, name, key, change)
				if err != nil || registered.Version != version || registered.DisplayName != want {
					t.Fatalf("register %s: %+v, %v", key, registered, err)
				}
				return registered
			}

			first := register("labels-1", set("  Größe 🚀 "), 1, "Größe 🚀")
			expect("Größe 🚀", 1)
			second := register("labels-2", keep, 2, "Größe 🚀")
			if second.ContentHash != first.ContentHash {
				t.Fatal("display name changed the content hash")
			}

			label, latest, err := kind.update(client, name, set("Edited"))
			if err != nil || label != "Edited" || latest != 2 {
				t.Fatalf("update: %q at version %d, %v", label, latest, err)
			}
			expect("Edited", 2)
			replay := register("labels-1", set("Größe 🚀"), 1, "Edited")
			if replay.Created || replay.ID != first.ID || replay.ContentHash != first.ContentHash {
				t.Fatalf("replay after an edit: %+v", replay)
			}
			for _, changed := range []elcapitan.DisplayNameChange{keep, set("Different"), elcapitan.ClearDisplayName()} {
				_, err := kind.register(client, name, "labels-1", changed)
				checkRegistryError(t, err, http.StatusConflict, "idempotency_conflict")
			}
			_, err = kind.register(client, name, "labels-invalid", set("line\nbreak"))
			checkRegistryError(t, err, http.StatusBadRequest, "invalid_input")
			expect("Edited", 2)

			register("labels-3", elcapitan.ClearDisplayName(), 3, "")
			expect("", 3)
			register("labels-4", set("Restored"), 4, "Restored")
			if label, latest, err = kind.update(client, name, elcapitan.ClearDisplayName()); err != nil || label != "" || latest != 4 {
				t.Fatalf("clear: %q at version %d, %v", label, latest, err)
			}
			expect("", 4)

			// A label is not unique, and another tenant cannot reach this definition.
			if twin, err := kind.register(client, "repo.twin", "twin", set("Shared label")); err != nil || twin.DisplayName != "Shared label" {
				t.Fatalf("twin: %+v, %v", twin, err)
			}
			if label, _, err := kind.update(client, name, set("Shared label")); err != nil || label != "Shared label" {
				t.Fatalf("duplicate label was rejected: %q, %v", label, err)
			}
			_, _, err = kind.update(other, name, set("Stolen"))
			checkRegistryError(t, err, http.StatusNotFound, "not_found")
			_, _, err = kind.update(client, "repo.missing", set("Missing"))
			checkRegistryError(t, err, http.StatusNotFound, "not_found")
			registryHTTP(t, server.URL, http.MethodPatch, kind.path+"/"+name, "", "", `{"display_name":"x"}`, http.StatusUnauthorized)
			for _, body := range []string{`{}`, `{"name":"x"}`, `{"display_name":""}`, `{"display_name":"x","version":1}`,
				`{"display_name":"` + strings.Repeat("a", 129) + `"}`} {
				registryHTTP(t, server.URL, http.MethodPatch, kind.path+"/"+name, otherKey, "", body, http.StatusBadRequest)
			}
			expect("Shared label", 4)
		})
	}
}

func TestDefinitionUpdatesAndRegistrationsKeepEachOther(t *testing.T) {
	database, _ := postgrestest.New(t, true)
	server := registryTestServer(t, database)
	client := registryTestClient(t, server.URL, newIntegrationActor(t, database, "label-writer").key)
	kinds := definitionKinds(t)
	if _, err := kinds[0].register(client, "shared.step", "shared-step", elcapitan.DisplayNameChange{}); err != nil {
		t.Fatal(err)
	}
	for _, kind := range kinds {
		t.Run(kind.name, func(t *testing.T) {
			const (
				name    = "repo.contended"
				writers = 8
			)
			if _, err := kind.register(client, name, "contended", elcapitan.SetDisplayName("Original")); err != nil {
				t.Fatal(err)
			}
			start := make(chan struct{})
			failures := make(chan error, writers+1)
			var group sync.WaitGroup
			for index := range writers {
				group.Go(func() {
					<-start
					_, err := kind.register(client, name, fmt.Sprintf("contended-%d", index), elcapitan.DisplayNameChange{})
					failures <- err
				})
			}
			group.Go(func() {
				<-start
				_, _, err := kind.update(client, name, elcapitan.SetDisplayName("Edited"))
				failures <- err
			})
			close(start)
			group.Wait()
			close(failures)
			for err := range failures {
				if err != nil {
					t.Fatal(err)
				}
			}
			labels, versions, err := kind.labels(client, name)
			if err != nil || versions != writers+1 {
				t.Fatalf("%d versions, %v", versions, err)
			}
			for _, label := range labels {
				if label != "Edited" {
					t.Fatalf("a registration reverted the edit: %q", labels)
				}
			}
		})
	}
}

func TestGlobalDefinitionDisplayNamesBelongToOperators(t *testing.T) {
	database, options := postgrestest.New(t, true)
	server := registryTestServer(t, database)
	operator := runRegistryCLI[cliIssuedKey](t, options, "operator-key", "create", "--name", "admin")
	actor := newIntegrationActor(t, database, "label-tenant")
	client := registryTestClient(t, server.URL, actor.key)

	installed := runRegistryCLI[cliRegistration](t, options, "builtin", "install")
	if installed.DisplayName != "SHA-256 Digest" {
		t.Fatalf("built-in label = %q", installed.DisplayName)
	}
	const adminPath = "/v1/admin/task-definitions/data.sha256"
	registryHTTP(t, server.URL, http.MethodPatch, adminPath, actor.key, "", `{"display_name":"Tenant"}`, http.StatusUnauthorized)
	registryHTTP(t, server.URL, http.MethodPatch, "/v1/task-definitions/data.sha256", operator.APIKey, "", `{"display_name":"Operator"}`, http.StatusUnauthorized)
	registryHTTP(t, server.URL, http.MethodPatch, "/v1/admin/task-definitions/data.missing", operator.APIKey, "", `{"display_name":"x"}`, http.StatusNotFound)
	_, err := client.UpdateTaskDefinition(t.Context(), "data.sha256", elcapitan.UpdateTaskDefinitionRequest{DisplayName: elcapitan.SetDisplayName("Tenant")})
	checkRegistryError(t, err, http.StatusNotFound, "not_found")

	// The same identifier in the tenant is another definition with its own label.
	private, _, err := client.RegisterTaskDefinition(t.Context(), elcapitan.RegisterTaskDefinitionRequest{
		IdempotencyKey: "private", Name: "data.sha256", DisplayName: elcapitan.SetDisplayName("Private digest"),
		InputSchema: json.RawMessage("true"), OutputSchema: json.RawMessage("true"),
	})
	if err != nil {
		t.Fatal(err)
	}
	expect := func(global string) {
		t.Helper()
		page, err := client.ListTaskDefinitions(t.Context(), elcapitan.ListTaskDefinitionsOptions{Scope: elcapitan.GlobalScope})
		if err != nil || len(page.Items) != 1 || page.Items[0].DisplayName != global {
			t.Fatalf("global label in %+v, want %q: %v", page.Items, global, err)
		}
		own, err := client.GetTaskDefinitionVersion(t.Context(), "data.sha256", 1, elcapitan.GetTaskDefinitionVersionOptions{})
		if err != nil || own.DisplayName != "Private digest" || own.ID != private.ID {
			t.Fatalf("private definition = %+v, %v", own, err)
		}
	}
	expect("SHA-256 Digest")

	body, _ := registryHTTP(t, server.URL, http.MethodPatch, adminPath, operator.APIKey, "", `{"display_name":"Operator digest"}`, http.StatusOK)
	var edited cliDefinition
	if err := json.Unmarshal([]byte(body), &edited); err != nil || edited.Scope != "global" || edited.DisplayName != "Operator digest" || edited.LatestVersion != 1 {
		t.Fatalf("operator update = %s, %v", body, err)
	}
	expect("Operator digest")
	if again := runRegistryCLI[cliRegistration](t, options, "builtin", "install"); again.Created || again.DisplayName != "Operator digest" || again.ID != installed.ID {
		t.Fatalf("reinstallation changed an operator edit: %+v", again)
	}

	for _, change := range []struct {
		arguments []string
		want      string
	}{
		{[]string{"--display-name", " CLI digest "}, "CLI digest"},
		{[]string{"--clear-display-name"}, ""},
	} {
		arguments := append([]string{"global-definition", "update", "--name", "data.sha256"}, change.arguments...)
		if updated := runRegistryCLI[cliDefinition](t, options, arguments...); updated.DisplayName != change.want || updated.LatestVersion != 1 {
			t.Fatalf("CLI update = %+v, want %q", updated, change.want)
		}
		expect(change.want)
	}

	file := filepath.Join(t.TempDir(), "definition.json")
	for index, member := range []struct {
		text, want string
	}{
		{`,"display_name":" From file "`, "From file"},
		{``, "From file"},
		{`,"display_name":null`, ""},
	} {
		if err := os.WriteFile(file, []byte(`{"name":"cli.labelled","input_schema":true,"output_schema":true`+member.text+`}`), 0600); err != nil {
			t.Fatal(err)
		}
		registered := runRegistryCLI[cliRegistration](t, options, "global-definition", "register", "--file", file,
			"--idempotency-key", fmt.Sprintf("file-%d", index))
		if registered.DisplayName != member.want || registered.Version != int64(index+1) {
			t.Fatalf("registration from %q = %+v", member.text, registered)
		}
	}
	exact := runRegistryCLI[cliContract](t, options, "global-definition", "get", "--name", "data.sha256", "--version", "1")
	if exact.ContentHash != installed.ContentHash {
		t.Fatal("display name edits changed the installed contract")
	}
}

func TestSuspendedTenantCannotCommitDefinitionUpdate(t *testing.T) {
	database, _ := postgrestest.New(t, true)
	server := registryTestServer(t, database)
	actor := newIntegrationActor(t, database, "label-suspended")
	client := registryTestClient(t, server.URL, actor.key)
	kinds := definitionKinds(t)
	for _, name := range []string{"shared.step", "repo.kept"} {
		if _, err := kinds[0].register(client, name, name, elcapitan.SetDisplayName("Kept")); err != nil {
			t.Fatal(err)
		}
	}
	setStatus := func(status tenant.Status) {
		t.Helper()
		if err := database.ORM().Exec("UPDATE tenants SET status = ? WHERE id = ?", status, actor.scope.TenantID).Error; err != nil {
			t.Fatal(err)
		}
	}
	setStatus(tenant.StatusSuspended)
	_, _, err := kinds[0].update(client, "repo.kept", elcapitan.SetDisplayName("Changed"))
	checkRegistryError(t, err, http.StatusForbidden, "tenant_suspended")
	setStatus(tenant.StatusActive)
	if labels, _, err := kinds[0].labels(client, "repo.kept"); err != nil || labels[0] != "Kept" {
		t.Fatalf("labels = %q, %v", labels, err)
	}
}
