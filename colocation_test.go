package workflow_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

type receiverLocation struct {
	typeKey string
	method  string
	file    string
}

// Include tagged files and test doubles: ownership should remain clear regardless
// of which build configuration is currently selected.
func TestTypesAndReceiverMethodsShareFiles(t *testing.T) {
	owners := make(map[string]string)
	var methods []receiverLocation
	err := filepath.WalkDir(".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if path != "." && (strings.HasPrefix(entry.Name(), ".") || entry.Name() == "vendor") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") {
			return nil
		}
		return collectTypeOwnership(path, owners, &methods)
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, method := range methods {
		if owner, found := owners[method.typeKey]; !found || owner != method.file {
			t.Errorf("%s: method %s belongs beside %s in %s", method.file, method.method, method.typeKey, owner)
		}
	}
}

func collectTypeOwnership(path string, owners map[string]string, methods *[]receiverLocation) error {
	file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
	if err != nil {
		return err
	}
	packageKey := filepath.ToSlash(filepath.Dir(path)) + ":" + file.Name.Name
	for _, declaration := range file.Decls {
		switch declaration := declaration.(type) {
		case *ast.GenDecl:
			if declaration.Tok != token.TYPE {
				continue
			}
			for _, specification := range declaration.Specs {
				typeName := specification.(*ast.TypeSpec).Name.Name
				owners[packageKey+"."+typeName] = path
			}
		case *ast.FuncDecl:
			if declaration.Recv != nil {
				*methods = append(*methods, receiverLocation{
					typeKey: packageKey + "." + receiverTypeName(declaration.Recv.List[0].Type),
					method:  declaration.Name.Name,
					file:    path,
				})
			}
		}
	}
	return nil
}

func receiverTypeName(receiver ast.Expr) string {
	switch receiver := receiver.(type) {
	case *ast.Ident:
		return receiver.Name
	case *ast.StarExpr:
		return receiverTypeName(receiver.X)
	case *ast.IndexExpr:
		return receiverTypeName(receiver.X)
	case *ast.IndexListExpr:
		return receiverTypeName(receiver.X)
	default:
		return ""
	}
}
