package engine_test

import (
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const brunoCollection = "api/bruno"

var (
	brunoMethod       = regexp.MustCompile(`(?m)^  method: ([A-Z]+)$`)
	brunoURL          = regexp.MustCompile(`(?m)^  url: "\{\{baseUrl\}\}(/[^"?]*)(?:\?[^"]*)?"$`)
	brunoName         = regexp.MustCompile(`(?m)^  name: (.+)$`)
	brunoSequence     = regexp.MustCompile(`(?m)^  seq: (\d+)$`)
	brunoNumberedName = regexp.MustCompile(`^\d+ `)
	brunoVariable     = regexp.MustCompile(`\{\{[^}]+\}\}`)
	pathParameter     = regexp.MustCompile(`^\{[^}]+\}$`)
)

// Every documented operation needs a request, and every request must call a
// documented operation. Paths compare by segment, so a variable or an example
// value can fill an OpenAPI path parameter.
func TestBrunoCollectionCoversOpenAPI(t *testing.T) {
	uncovered := readOpenAPIOperations(t)
	documented := slices.Clone(uncovered)
	for path, source := range readBrunoFiles(t) {
		if filepath.Base(path) == "folder.yml" {
			continue
		}
		method, url := brunoMethod.FindStringSubmatch(source), brunoURL.FindStringSubmatch(source)
		if method == nil || url == nil {
			t.Errorf("%s: missing a method or a {{baseUrl}} URL", path)
			continue
		}
		matchesRequest := func(operation string) bool {
			return operationMatches(operation, method[1], url[1])
		}
		if !slices.ContainsFunc(documented, matchesRequest) {
			t.Errorf("%s: %s %s is not in api/openapi.json", path, method[1], url[1])
		}
		uncovered = slices.DeleteFunc(uncovered, matchesRequest)
	}
	for _, operation := range uncovered {
		t.Errorf("%s has no request in %s", operation, brunoCollection)
	}
}

// Bruno orders by seq and displays info.name. Keep paths readable without
// duplicating sequence numbers, and require unique positive sibling sequences.
func TestBrunoCollectionMetadata(t *testing.T) {
	files := readBrunoFiles(t)
	type siblingSequence struct {
		folder   string
		sequence int
	}
	usedSequences := make(map[siblingSequence]string)
	for path, source := range files {
		parent := filepath.Dir(path)
		name := strings.TrimSuffix(filepath.Base(path), ".yml")
		if filepath.Base(path) == "folder.yml" {
			name = filepath.Base(parent)
			parent = filepath.Dir(parent)
		}
		if brunoNumberedName.MatchString(name) {
			t.Errorf("%s: filenames and folders must not have numeric sequence prefixes", path)
		}
		declaredName := brunoName.FindStringSubmatch(source)
		if declaredName == nil || declaredName[1] != name {
			t.Errorf("%s: info must declare name %q", path, name)
		}
		if parent != brunoCollection {
			if _, found := files[filepath.Join(parent, "folder.yml")]; !found {
				t.Errorf("%s: its parent folder has no folder.yml", path)
			}
		}
		declaredSequence := brunoSequence.FindStringSubmatch(source)
		if declaredSequence == nil {
			t.Errorf("%s: info must declare a positive seq", path)
			continue
		}
		sequence, err := strconv.Atoi(declaredSequence[1])
		if err != nil || sequence < 1 {
			t.Errorf("%s: info must declare a positive seq", path)
			continue
		}
		key := siblingSequence{folder: parent, sequence: sequence}
		if previous, found := usedSequences[key]; found {
			t.Errorf("%s and %s: duplicate seq %d in %s", path, previous, sequence, parent)
		}
		usedSequences[key] = path
	}
}

func readOpenAPIOperations(t *testing.T) []string {
	t.Helper()
	raw, err := os.ReadFile("api/openapi.json")
	if err != nil {
		t.Fatal(err)
	}
	var contract struct {
		Paths map[string]map[string]json.RawMessage `json:"paths"`
	}
	if err := json.Unmarshal(raw, &contract); err != nil {
		t.Fatal(err)
	}
	methods := []string{"get", "head", "post", "put", "patch", "delete"}
	var operations []string
	for path, members := range contract.Paths {
		for member := range members {
			if slices.Contains(methods, member) {
				operations = append(operations, strings.ToUpper(member)+" "+path)
			}
		}
	}
	slices.Sort(operations)
	return operations
}

func readBrunoFiles(t *testing.T) map[string]string {
	t.Helper()
	files := make(map[string]string)
	err := filepath.WalkDir(brunoCollection, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		isRequestFile := filepath.Ext(path) == ".yml" && filepath.Dir(path) != brunoCollection
		if entry.IsDir() || !isRequestFile || filepath.Base(filepath.Dir(path)) == "environments" {
			return nil
		}
		source, err := os.ReadFile(path)
		files[path] = string(source)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func operationMatches(operation, method, path string) bool {
	documentedMethod, documentedPath, _ := strings.Cut(operation, " ")
	documentedSegments, segments := strings.Split(documentedPath, "/"), strings.Split(path, "/")
	if documentedMethod != method || len(documentedSegments) != len(segments) {
		return false
	}
	for index, documented := range documentedSegments {
		if pathParameter.MatchString(documented) {
			continue
		}
		if brunoVariable.MatchString(segments[index]) || documented != segments[index] {
			return false
		}
	}
	return true
}
