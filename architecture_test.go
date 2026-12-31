package engine_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const modulePath = "github.com/vsinghania/el-capitan/"
const sdkModulePath = modulePath + "sdk/go"

type packageBoundary struct {
	dependencies []string
	core         bool
	serviceTypes []string
}

// Keep the dependency policy explicit when introducing a capability or adapter.
func capabilityBoundaries() map[string]packageBoundary {
	return map[string]packageBoundary{
		"schedule": {
			dependencies: []string{"platform/backoff", "platform/identity", "platform/jsondocument", "task/taskpolicy", "taskdefinition", "tenant", "workflowdefinition", "workflowrun"},
			core:         true,
			serviceTypes: []string{"scheduleService", "Scheduler"},
		},
		"schedule/internal/postgres": {dependencies: []string{"schedule", "tenant", "tenant/admission", "workflowrun", "platform/postgres"}},
		"schedule/factory": {dependencies: []string{
			"schedule", "schedule/internal/postgres", "workflowrun/factory", "platform/cronexpr", "platform/identity", "platform/postgres",
		}},
		"httpserver/internal/schedules": {dependencies: []string{
			"schedule", "task/taskpolicy", "taskdefinition", "tenant", "workflowdefinition", "workflowrun", "httpserver/internal/authentication",
		}},
		"platform/cronexpr": {},
		"integrationtest": {dependencies: []string{
			"platform/jsondocument", "platform/jsonschema", "platform/postgres", "platform/rabbitmq", "provisioning", "provisioning/factory",
			"task/taskpolicy", "taskdefinition", "taskdefinition/factory", "tenant", "workerwire",
		}},
		"tenant":                           {core: true, serviceTypes: []string{"tenantService"}, dependencies: []string{"platform/identity"}},
		"tenant/admission":                 {dependencies: []string{"tenant"}},
		"provisioning":                     {core: true, serviceTypes: []string{"provisioningService"}, dependencies: []string{"authentication", "platform/identity", "tenant"}},
		"provisioning/internal/encryption": {dependencies: []string{"provisioning", "tenant"}},
		"provisioning/internal/postgres":   {dependencies: []string{"authentication", "platform/postgres", "provisioning", "tenant"}},
		"provisioning/internal/rabbitmq":   {dependencies: []string{"provisioning", "tenant"}},
		"provisioning/factory": {dependencies: []string{
			"authentication", "authentication/factory", "platform/identity", "platform/postgres", "provisioning",
			"provisioning/internal/encryption", "provisioning/internal/postgres", "provisioning/internal/rabbitmq", "tenant/factory",
		}},
		"httpserver/internal/tenants":        {dependencies: []string{"authentication", "provisioning", "tenant", "httpserver/internal/authentication"}},
		"tenant/internal/postgres":           {dependencies: []string{"tenant", "platform/postgres"}},
		"tenant/factory":                     {dependencies: []string{"tenant", "tenant/internal/postgres", "platform/postgres"}},
		"authentication":                     {core: true, serviceTypes: []string{"Service"}, dependencies: []string{"tenant", "platform/identity"}},
		"authentication/internal/postgres":   {dependencies: []string{"authentication", "tenant", "platform/postgres"}},
		"authentication/factory":             {dependencies: []string{"authentication", "authentication/internal/postgres", "platform/identity", "platform/postgres"}},
		"httpserver/internal/authentication": {dependencies: []string{"authentication", "tenant"}},
		"httpserver/internal/administration": {dependencies: []string{"authentication", "provisioning", "tenant", "httpserver/internal/authentication", "platform/jsondocument"}},
		"task":                               {core: true, serviceTypes: []string{"taskService"}, dependencies: []string{"task/taskpolicy", "taskdefinition", "tenant", "platform/identity", "platform/jsondocument"}},
		"task/taskpolicy":                    {core: true},
		"displayname":                        {core: true},
		"health":                             {core: true, serviceTypes: []string{"Service"}},
		"task/internal/postgres":             {dependencies: []string{"task", "task/taskpolicy", "taskdefinition", "tenant", "tenant/admission", "platform/postgres"}},
		"taskdefinition": {
			dependencies: []string{"displayname", "task/taskpolicy", "tenant", "platform/identity", "platform/jsondocument"},
			core:         true,
			serviceTypes: []string{"definitionService"},
		},
		"taskdefinition/internal/postgres": {dependencies: []string{"task/taskpolicy", "taskdefinition", "tenant", "tenant/admission", "platform/postgres"}},
		"taskdefinition/factory": {dependencies: []string{
			"platform/identity", "platform/jsonschema", "platform/postgres", "taskdefinition", "taskdefinition/internal/postgres",
		}},
		"task/factory": {dependencies: []string{
			"task", "task/internal/postgres", "task/taskpolicy", "platform/postgres", "platform/identity", "platform/jsonschema",
		}},
		"httpserver":                              {},
		"httpserver/internal/tasks":               {dependencies: []string{"task", "task/taskpolicy", "taskdefinition", "tenant", "execution", "platform/jsondocument", "httpserver/internal/authentication"}},
		"httpserver/internal/workers":             {dependencies: []string{"execution", "taskdefinition", "httpserver/internal/authentication", "platform/jsondocument", "workerwire"}},
		"httpserver/internal/taskdefinitions":     {dependencies: []string{"displayname", "taskdefinition", "task/taskpolicy", "tenant", "httpserver/internal/authentication", "platform/jsondocument"}},
		"workflowdefinition":                      {core: true, serviceTypes: []string{"definitionService"}, dependencies: []string{"displayname", "task/taskpolicy", "taskdefinition", "tenant", "platform/identity", "platform/jsondocument"}},
		"workflowdefinition/internal/postgres":    {dependencies: []string{"workflowdefinition", "taskdefinition", "tenant", "tenant/admission", "platform/postgres"}},
		"workflowdefinition/factory":              {dependencies: []string{"workflowdefinition", "workflowdefinition/internal/postgres", "task/taskpolicy", "platform/identity", "platform/jsonschema", "platform/postgres"}},
		"httpserver/internal/workflowdefinitions": {dependencies: []string{"displayname", "tenant", "workflowdefinition", "task/taskpolicy", "platform/jsondocument", "httpserver/internal/authentication", "httpserver/internal/workflowspec"}},
		"httpserver/internal/workflowspec":        {dependencies: []string{"workflowdefinition", "taskdefinition", "task/taskpolicy"}},
		"httpserver/internal/workflowruns":        {dependencies: []string{"tenant", "workflowrun", "workflowdefinition", "task", "task/taskpolicy", "taskdefinition", "platform/jsondocument", "httpserver/internal/authentication", "httpserver/internal/workflowspec"}},
		"workflowrun":                             {core: true, serviceTypes: []string{"runService"}, dependencies: []string{"workflowdefinition", "task", "taskdefinition", "task/taskpolicy", "tenant", "platform/identity", "platform/jsondocument"}},
		"workflowrun/internal/postgres":           {dependencies: []string{"workflowrun", "workflowdefinition", "task", "tenant", "tenant/admission", "platform/postgres"}},
		"workflowrun/factory":                     {dependencies: []string{"workflowrun", "workflowrun/internal/postgres", "task/taskpolicy", "platform/identity", "platform/jsonschema", "platform/postgres"}},
		"httpserver/factory":                      {dependencies: []string{"httpserver", "schedule", "workflowdefinition", "workflowrun", "httpserver/internal/schedules", "httpserver/internal/workflowdefinitions", "httpserver/internal/workflowruns", "httpserver/internal/tasks", "httpserver/internal/workers", "httpserver/internal/taskdefinitions", "httpserver/internal/authentication", "httpserver/internal/administration", "httpserver/internal/tenants", "provisioning", "task", "execution", "taskdefinition", "tenant", "authentication"}},
		"config":                                  {dependencies: []string{"execution", "task/taskpolicy", "orchestration", "schedule"}},
		"orchestration":                           {core: true, serviceTypes: []string{"Service"}, dependencies: []string{"platform/backoff", "task", "tenant", "workflowdefinition", "workflowrun"}},
		"orchestration/internal/postgres":         {dependencies: []string{"orchestration", "task", "workflowrun", "platform/postgres"}},
		"orchestration/factory":                   {dependencies: []string{"orchestration", "orchestration/internal/postgres", "platform/identity", "platform/jsonschema", "platform/postgres"}},
		"platform/backoff":                        {},
		"platform/postgres":                       {},
		"platform/postgres/postgrestest":          {dependencies: []string{"platform/postgres"}},
		"platform/rabbitmq":                       {dependencies: []string{"workerwire"}},
		"workerwire":                              {},
		"execution":                               {dependencies: []string{"platform/identity", "platform/jsondocument", "platform/backoff", "taskdefinition", "tenant"}, core: true, serviceTypes: []string{"Service", "LifecycleService"}},
		"execution/internal/postgres":             {dependencies: []string{"execution", "task", "taskdefinition", "tenant", "tenant/admission", "platform/postgres"}},
		"execution/factory":                       {dependencies: []string{"execution", "execution/internal/postgres", "platform/identity", "platform/postgres", "platform/jsonschema"}},
		"dispatch":                                {core: true, dependencies: []string{"tenant"}, serviceTypes: []string{"Service", "Publisher"}},
		"dispatch/internal/postgres":              {dependencies: []string{"dispatch"}},
		"dispatch/internal/rabbitmq":              {dependencies: []string{"dispatch", "platform/rabbitmq", "workerwire"}},
		"dispatch/factory":                        {dependencies: []string{"dispatch", "dispatch/internal/postgres", "dispatch/internal/rabbitmq", "platform/identity", "platform/postgres"}},
		"platform/telemetry":                      {dependencies: []string{"execution", "orchestration", "schedule", "task", "workflowrun"}},
		"platform/identity":                       {},
		"platform/jsondocument":                   {},
		"platform/jsonschema":                     {dependencies: []string{"platform/jsondocument"}},
	}
}

func TestCapabilityDependencyBoundaries(t *testing.T) {
	boundaries := capabilityBoundaries()
	visited := make(map[string]bool)
	err := filepath.WalkDir("internal", func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		packagePath := strings.TrimPrefix(filepath.ToSlash(filepath.Dir(path)), "internal/")
		boundary, declared := boundaries[packagePath]
		if !declared {
			t.Errorf("%s has no declared capability dependency boundary", packagePath)
			return nil
		}
		visited[packagePath] = true
		return checkArchitectureFile(t, path, packagePath, boundary)
	})
	if err != nil {
		t.Fatal(err)
	}
	for packagePath := range boundaries {
		if !visited[packagePath] {
			t.Errorf("declared package %s was not checked", packagePath)
		}
	}
}

func checkArchitectureFile(t *testing.T, path, packagePath string, boundary packageBoundary) error {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ParseComments)
	if err != nil {
		return err
	}
	integrationHarness := packagePath == "integrationtest" && isIntegrationSource(file)
	if packagePath == "integrationtest" && !integrationHarness {
		t.Errorf("%s must be restricted to integration builds", path)
	}
	checkInterfaceNames(t, path, file)
	for _, imported := range file.Imports {
		name, err := strconv.Unquote(imported.Path.Value)
		if err != nil {
			return err
		}
		if integrationHarness && name == sdkModulePath {
			continue
		}
		checkDependency(t, path, name, boundary)
	}
	if boundary.core {
		checkCoreDeclarations(t, path, file, boundary.serviceTypes)
	}
	if strings.HasSuffix(packagePath, "/internal/postgres") {
		checkPrivateRepositoryTypes(t, path, file)
	}
	return nil
}

func checkInterfaceNames(t *testing.T, path string, file *ast.File) {
	t.Helper()
	ast.Inspect(file, func(node ast.Node) bool {
		declaration, ok := node.(*ast.TypeSpec)
		if !ok {
			return true
		}
		if _, isInterface := declaration.Type.(*ast.InterfaceType); !isInterface {
			return true
		}

		name := declaration.Name.Name
		responsibility, hasPrefix := strings.CutPrefix(name, "I")
		if !hasPrefix || !ast.IsExported(responsibility) || strings.HasSuffix(name, "Interface") {
			t.Errorf("%s: interface %s must use the IXyz naming convention", path, name)
		}
		return true
	})
}

func checkDependency(t *testing.T, path, name string, boundary packageBoundary) {
	t.Helper()
	if strings.HasPrefix(name, modulePath) {
		dependency := strings.TrimPrefix(name, modulePath+"internal/")
		if !slices.Contains(boundary.dependencies, dependency) {
			t.Errorf("%s imported forbidden project dependency %s", path, name)
		}
	} else if boundary.core && strings.Contains(strings.Split(name, "/")[0], ".") {
		t.Errorf("%s imported infrastructure dependency %s", path, name)
	}
	if boundary.core && (name == "database/sql" || name == "net/http" || name == "os") {
		t.Errorf("%s imported external I/O dependency %s", path, name)
	}
}

func checkCoreDeclarations(t *testing.T, path string, file *ast.File, serviceTypes []string) {
	t.Helper()
	ast.Inspect(file, func(node ast.Node) bool {
		field, ok := node.(*ast.Field)
		if ok && field.Tag != nil {
			tag := field.Tag.Value
			if strings.Contains(tag, "gorm:") || strings.Contains(tag, "json:") {
				t.Errorf("%s mixed a persistence/transport model into the core", path)
			}
		}
		return true
	})
	for _, declaration := range file.Decls {
		operation, ok := declaration.(*ast.FuncDecl)
		if ok && ast.IsExported(operation.Name.Name) && takesContext(operation) && !isServiceMethod(operation, serviceTypes) {
			t.Errorf("%s exposed operation %s outside the domain service", path, operation.Name.Name)
		}
	}
}

func takesContext(operation *ast.FuncDecl) bool {
	if len(operation.Type.Params.List) == 0 {
		return false
	}
	parameter, ok := operation.Type.Params.List[0].Type.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	qualifier, ok := parameter.X.(*ast.Ident)
	return ok && qualifier.Name == "context" && parameter.Sel.Name == "Context"
}

func isServiceMethod(operation *ast.FuncDecl, serviceTypes []string) bool {
	if operation.Recv == nil {
		return false
	}
	receiver := operation.Recv.List[0].Type
	if pointer, ok := receiver.(*ast.StarExpr); ok {
		receiver = pointer.X
	}
	name, ok := receiver.(*ast.Ident)
	return ok && slices.Contains(serviceTypes, name.Name)
}

func checkPrivateRepositoryTypes(t *testing.T, path string, file *ast.File) {
	t.Helper()
	ast.Inspect(file, func(node ast.Node) bool {
		declaration, ok := node.(*ast.TypeSpec)
		if ok && ast.IsExported(declaration.Name.Name) {
			if _, concrete := declaration.Type.(*ast.StructType); concrete {
				t.Errorf("%s exposed concrete persistence type %s", path, declaration.Name.Name)
			}
		}
		return true
	})
}

// Integration tests may exercise the public client and worker through the
// workspace. Scan source files directly so build tags cannot hide violations.
func TestServerSDKBoundary(t *testing.T) {
	err := filepath.WalkDir(".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if path != "." && (strings.HasPrefix(entry.Name(), ".") || path == "sdk" || entry.Name() == "vendor") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") {
			return nil
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly|parser.ParseComments)
		if err != nil {
			return err
		}
		integration := isIntegrationSource(file)
		testOrHarness := strings.HasSuffix(path, "_test.go") || filepath.ToSlash(filepath.Dir(path)) == "internal/integrationtest"
		for _, imported := range file.Imports {
			name, err := strconv.Unquote(imported.Path.Value)
			if err != nil {
				return err
			}
			switch {
			case name == strings.TrimSuffix(modulePath, "/"), name == modulePath+"stdlib":
				t.Errorf("%s imported obsolete SDK package %s", path, name)
			case name == sdkModulePath, strings.HasPrefix(name, sdkModulePath+"/"):
				if !testOrHarness || !integration ||
					(name != sdkModulePath && name != sdkModulePath+"/stdlib") {
					t.Errorf("%s imported SDK package outside the public integration boundary: %s", path, name)
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func isIntegrationSource(file *ast.File) bool {
	return slices.ContainsFunc(file.Comments, func(group *ast.CommentGroup) bool {
		if group.Pos() > file.Package {
			return false
		}
		return slices.ContainsFunc(group.List, func(comment *ast.Comment) bool {
			return comment.Text == "//go:build integration" || comment.Text == "//go:build integration && reliability"
		})
	})
}
