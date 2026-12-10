package workflow_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

const (
	engineModule = "github.com/vsinghania/workflow-engine"
	sdkModule    = engineModule + "/worker-sdk/go"
)

func TestSDKDoesNotImportEnginePackages(t *testing.T) {
	err := filepath.WalkDir(".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || !strings.HasSuffix(path, ".go") {
			return err
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			return err
		}
		for _, imported := range file.Imports {
			name, err := strconv.Unquote(imported.Path.Value)
			if err != nil {
				return err
			}
			if name == engineModule || (strings.HasPrefix(name, engineModule+"/") &&
				name != sdkModule && !strings.HasPrefix(name, sdkModule+"/")) {
				t.Errorf("%s imported server package %s", path, name)
			}
			if strings.HasPrefix(filepath.ToSlash(path), "examples/") && strings.HasPrefix(name, sdkModule+"/internal/") {
				t.Errorf("%s imported private SDK package %s", path, name)
			}
			if filepath.Dir(path) == "." && strings.HasPrefix(name, sdkModule+"/internal/") {
				qualifier := filepath.Base(name)
				if imported.Name != nil {
					qualifier = imported.Name.Name
				}
				checkPublicDeclarations(t, path, qualifier, file)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func checkPublicDeclarations(t *testing.T, path, qualifier string, file *ast.File) {
	t.Helper()
	for _, declaration := range file.Decls {
		var signature ast.Node
		switch declaration := declaration.(type) {
		case *ast.FuncDecl:
			if declaration.Name.IsExported() {
				signature = declaration.Type
			}
		case *ast.GenDecl:
			signature = declaration
		}
		ast.Inspect(signature, func(node ast.Node) bool {
			switch node := node.(type) {
			case *ast.TypeSpec:
				return node.Name.IsExported()
			case *ast.ValueSpec:
				return false
			case *ast.SelectorExpr:
				if name, ok := node.X.(*ast.Ident); ok && name.Name == qualifier {
					t.Errorf("%s exposes private SDK type %s.%s", path, qualifier, node.Sel.Name)
				}
			}
			return node != nil
		})
	}
}

func TestSDKModuleGraph(t *testing.T) {
	command := exec.CommandContext(t.Context(), "go", "list", "-m", "-f", "{{.Path}}", "all")
	command.Env = append(command.Environ(), "GOWORK=off")
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("read independent SDK module graph: %v\n%s", err, output)
	}
	for _, module := range strings.Fields(string(output)) {
		if module == engineModule || strings.HasPrefix(module, engineModule+"/internal") ||
			strings.HasPrefix(module, "gorm.io/") || strings.HasPrefix(module, "github.com/jackc/") ||
			strings.HasPrefix(module, "github.com/golang-migrate/") || strings.HasPrefix(module, "github.com/lib/pq") ||
			strings.HasPrefix(module, "github.com/go-chi/") || strings.HasPrefix(module, "github.com/prometheus/") {
			t.Errorf("SDK module depends on server infrastructure %s", module)
		}
	}
}
