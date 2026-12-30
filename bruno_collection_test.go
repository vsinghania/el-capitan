package engine_test

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

const (
	brunoCollection = "api/bruno"
	brunoAPI        = brunoCollection + "/API/"
	brunoTests      = brunoCollection + "/Tests/"
)

var (
	brunoMethod       = regexp.MustCompile(`(?m)^  method: ([A-Z]+)$`)
	brunoURL          = regexp.MustCompile(`(?m)^  url: "\{\{baseUrl\}\}(/[^"?]*)(?:\?[^"]*)?"$`)
	brunoName         = regexp.MustCompile(`(?m)^  name: (.+)$`)
	brunoSequence     = regexp.MustCompile(`(?m)^  seq: (\d+)$`)
	brunoNumberedName = regexp.MustCompile(`^\d+ `)
	brunoVariable     = regexp.MustCompile(`\{\{[^}]+\}\}`)
	brunoReference    = regexp.MustCompile(`\{\{([A-Za-z]\w*)\}\}|bru\.getVar\("(\w+)"\)`)
	brunoCapture      = regexp.MustCompile(`bru\.setVar\("(\w+)"`)
	brunoEnvironment  = regexp.MustCompile(`process\.env\.(\w+)|getProcessEnv\("(\w+)"\)`)
	brunoNextRequest  = regexp.MustCompile(`setNextRequest\("([^"]+)"\)`)
	brunoListEntry    = regexp.MustCompile(`^    - name: (.+)$`)
	brunoBody         = regexp.MustCompile(`(?m)^    type: json\n    data: \|-\n((?:      .*\n|\n)+)`)
	brunoScript       = regexp.MustCompile(`(?m)^    - type: ([a-z-]+)\n      code: \|-\n((?:        .*\n|\n)+)`)
	brunoUnguarded    = regexp.MustCompile(`(?m)^        bru\.setVar\([^\n]*res\.getBody\(\)`)
	brunoSecret       = regexp.MustCompile(`expect\([^\n]*(?:\.api_key\b|\bbroker_credentials|(?i:tenantKey|apiKey)\b)`)
	pathParameter     = regexp.MustCompile(`^\{[^}]+\}$`)
)

// Every documented operation needs a request in the API section, and every request
// must call a documented operation. Paths compare by segment, so a variable or an
// example value can fill an OpenAPI path parameter.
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
		if strings.HasPrefix(path, brunoAPI) {
			uncovered = slices.DeleteFunc(uncovered, matchesRequest)
		}
	}
	for _, operation := range uncovered {
		t.Errorf("%s has no request in %s", operation, brunoAPI)
	}
}

// Together, the API requests of an operation show each of its parameters and body
// members, and each request is valid once its variables have values. An optional
// parameter can be disabled.
func TestBrunoRequestsExposeContract(t *testing.T) {
	contract := readOpenAPIContract(t)
	compiler := jsonschema.NewCompiler()
	if err := compiler.AddResource("openapi.json", contract.document); err != nil {
		t.Fatal(err)
	}
	files := readBrunoFiles(t)
	for _, name := range readOpenAPIOperations(t) {
		method, template, _ := strings.Cut(name, " ")
		operation := contract.operation(template, method)
		shown := make(map[string]bool)
		for path, source := range files {
			if !strings.HasPrefix(path, brunoAPI) || filepath.Base(path) == "folder.yml" {
				continue
			}
			url := brunoURL.FindStringSubmatch(source)
			if !operationMatches(name, brunoMethod.FindStringSubmatch(source)[1], url[1]) {
				continue
			}
			inputs := append(brunoEntries(source, "params"), brunoEntries(source, "headers")...)
			for _, input := range inputs {
				shown[strings.ToLower(input)] = true
			}
			for _, parameter := range contract.parameters(template, operation) {
				required, _ := parameter["required"].(bool)
				if required && parameter["in"] != "path" && !slices.Contains(inputs, parameter["name"].(string)) {
					t.Errorf("%s: missing the required %s", path, parameter["name"])
				}
			}
			body := brunoBody.FindStringSubmatch(source)
			if (body != nil) != (operation["requestBody"] != nil) {
				t.Errorf("%s: the body does not match %s", path, name)
			}
			if body == nil || operation["requestBody"] == nil {
				continue
			}
			value, err := decodeBrunoBody(body[1])
			if err != nil {
				t.Errorf("%s: %v", path, err)
				continue
			}
			collectMembers(value, "", shown)
			location := "openapi.json#/paths/" + strings.ReplaceAll(template, "/", "~1") + "/" +
				strings.ToLower(method) + "/requestBody/content/application~1json/schema"
			schema, err := compiler.Compile(location)
			if err != nil {
				t.Fatal(err)
			}
			if err := schema.Validate(value); err != nil {
				t.Errorf("%s: %v", path, err)
			}
		}
		for _, parameter := range contract.parameters(template, operation) {
			if parameter["in"] != "path" && !shown[strings.ToLower(parameter["name"].(string))] {
				t.Errorf("%s: no request shows %s", name, parameter["name"])
			}
		}
		if body, ok := contract.resolve(operation["requestBody"]).(map[string]any); ok {
			schema := body["content"].(map[string]any)["application/json"].(map[string]any)["schema"]
			members := make(map[string]bool)
			contract.collectSchemaMembers(schema, "", members, nil)
			for member := range members {
				if !shown[member] {
					t.Errorf("%s: no request shows the body member %s", name, member)
				}
			}
		}
	}
}

// A variable must be defined where it is used. Tests keep their runtime variables to
// one scenario and set them from guarded responses. API requests share only last...
// variables and generate nothing.
func TestBrunoVariableScopes(t *testing.T) {
	files := readBrunoFiles(t)
	environment := readBrunoSource(t, "environments/Local.yml")
	example := readBrunoSource(t, ".env.example")
	global := brunoEntries(strings.ReplaceAll("\n"+environment, "\n", "\n  "), "variables")
	if !slices.Equal(global, []string{"baseUrl", "tenantApiKey", "operatorApiKey"}) {
		t.Errorf("Local.yml has %v; keep other variables in the folders that use them", global)
	}
	captured := make(map[string]string)
	for path, source := range files {
		scope := brunoScope(path)
		for _, match := range brunoCapture.FindAllStringSubmatch(source, -1) {
			name := match[1]
			if previous, found := captured[name]; found && previous != scope {
				t.Errorf("%s: %s is also set in %s", path, name, previous)
			}
			captured[name] = scope
			if strings.HasPrefix(name, "last") != (scope == brunoAPI) {
				t.Errorf("%s: only API requests set last... variables, found %s", path, name)
			}
		}
	}
	for path, source := range files {
		scope := brunoScope(path)
		defined := append(slices.Clone(global), brunoEntries(source, "variables")...)
		for folder := filepath.Dir(path); folder != brunoCollection; folder = filepath.Dir(folder) {
			defined = append(defined, brunoEntries(files[filepath.Join(folder, "folder.yml")], "variables")...)
		}
		for _, match := range brunoReference.FindAllStringSubmatch(source, -1) {
			name := match[1] + match[2]
			if !slices.Contains(defined, name) && captured[name] != scope {
				t.Errorf("%s: %s is not defined in its scope", path, name)
			}
		}
		for _, match := range brunoEnvironment.FindAllStringSubmatch(source+environment, -1) {
			if name := match[1] + match[2]; !strings.Contains(example, name+"=") {
				t.Errorf("%s: .env.example does not list %s", path, name)
			}
		}
		for _, script := range brunoScript.FindAllStringSubmatch(source, -1) {
			checkBrunoScript(t, path, script[1], script[2])
		}
	}
}

func checkBrunoScript(t *testing.T, path, kind, code string) {
	t.Helper()
	captures := brunoCapture.MatchString(code)
	switch {
	case kind == "tests" && captures:
		t.Errorf("%s: set variables in after-response, not in tests", path)
	case kind == "after-response" && brunoUnguarded.MatchString(code):
		t.Errorf("%s: check the status before setting variables", path)
	}
	if strings.HasPrefix(path, brunoAPI) {
		if kind == "tests" {
			t.Errorf("%s: put tests in %s", path, brunoTests)
		}
		if strings.Contains(code, "Date.now()") || strings.Contains(code, "Math.random()") {
			t.Errorf("%s: API requests must not generate values", path)
		}
	}
	for line := range strings.Lines(code) {
		if strings.Contains(line, ".test(") || strings.Contains(line, "Object.hasOwn(") {
			continue
		}
		if brunoSecret.MatchString(strings.ReplaceAll(line, ".api_key.id", "")) {
			t.Errorf("%s: a failed assertion would print a secret: %s", path, strings.TrimSpace(line))
		}
	}
}

// setNextRequest takes the first request with the name, so the name must be unique.
func TestBrunoScripts(t *testing.T) {
	files := readBrunoFiles(t)
	uses := make(map[string]int)
	for path := range files {
		uses[strings.TrimSuffix(filepath.Base(path), ".yml")]++
	}
	type script struct {
		Path string `json:"path"`
		Code string `json:"code"`
	}
	scripts := []script{{Path: "lib/dispatch.js", Code: readBrunoSource(t, "lib/dispatch.js")}}
	for path, source := range files {
		if declared := strings.Count(source, "\n      code: "); declared != len(brunoScript.FindAllString(source, -1)) {
			t.Errorf("%s: write each script as an indented code: |- block", path)
		}
		for _, match := range brunoScript.FindAllStringSubmatch(source, -1) {
			scripts = append(scripts, script{Path: path + " " + match[1], Code: match[2]})
		}
		for _, match := range brunoNextRequest.FindAllStringSubmatch(source, -1) {
			if uses[match[1]] != 1 {
				t.Errorf("%s: %d requests are named %q", path, uses[match[1]], match[1])
			}
		}
	}

	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("Node.js is not installed, so script syntax was not checked")
	}
	raw, err := json.Marshal(scripts)
	if err != nil {
		t.Fatal(err)
	}
	command := exec.CommandContext(t.Context(), node, "-e", `
		const AsyncFunction = (async () => {}).constructor;
		for (const { path, code } of JSON.parse(require("fs").readFileSync(0, "utf8"))) {
			try {
				new AsyncFunction(code);
			} catch (error) {
				console.log(path + ": " + error.message);
			}
		}`)
	command.Stdin = strings.NewReader(string(raw))
	if output, err := command.CombinedOutput(); err != nil || len(output) > 0 {
		t.Errorf("script syntax: %v\n%s", err, output)
	}
	dispatchTests := exec.CommandContext(t.Context(), node, "--test", filepath.Join(brunoCollection, "lib", "dispatch.test.js"))
	if output, err := dispatchTests.CombinedOutput(); err != nil {
		t.Errorf("dispatch helper tests: %v\n%s", err, output)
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
		if !strings.HasPrefix(path, brunoAPI) && !strings.HasPrefix(path, brunoTests) {
			t.Errorf("%s: requests belong in %s or %s", path, brunoAPI, brunoTests)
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
	methods := []string{"get", "head", "post", "put", "patch", "delete"}
	var operations []string
	for path, members := range readOpenAPIContract(t).document["paths"].(map[string]any) {
		for member := range members.(map[string]any) {
			if slices.Contains(methods, member) {
				operations = append(operations, strings.ToUpper(member)+" "+path)
			}
		}
	}
	slices.Sort(operations)
	return operations
}

type openAPIContract struct {
	document map[string]any
}

func readOpenAPIContract(t *testing.T) openAPIContract {
	t.Helper()
	file, err := os.Open("api/openapi.json")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	document, err := jsonschema.UnmarshalJSON(file)
	if err != nil {
		t.Fatal(err)
	}
	return openAPIContract{document: document.(map[string]any)}
}

func (contract openAPIContract) operation(path, method string) map[string]any {
	return contract.document["paths"].(map[string]any)[path].(map[string]any)[strings.ToLower(method)].(map[string]any)
}

// parameters includes those that the path item shares between its operations.
func (contract openAPIContract) parameters(path string, operation map[string]any) []map[string]any {
	shared, _ := contract.document["paths"].(map[string]any)[path].(map[string]any)["parameters"].([]any)
	own, _ := operation["parameters"].([]any)
	var parameters []map[string]any
	for _, parameter := range slices.Concat(shared, own) {
		parameters = append(parameters, contract.resolve(parameter).(map[string]any))
	}
	return parameters
}

func (contract openAPIContract) resolve(value any) any {
	object, _ := value.(map[string]any)
	reference, ok := object["$ref"].(string)
	if !ok {
		return value
	}
	var target any = contract.document
	for part := range strings.SplitSeq(strings.TrimPrefix(reference, "#/"), "/") {
		target = target.(map[string]any)[part]
	}
	return contract.resolve(target)
}

// collectSchemaMembers records the path of each declared member. It enters a
// recursive schema once.
func (contract openAPIContract) collectSchemaMembers(schema any, prefix string, members map[string]bool, entered []string) {
	object, _ := schema.(map[string]any)
	if reference, ok := object["$ref"].(string); ok {
		if slices.Contains(entered, reference) {
			return
		}
		entered = append(slices.Clone(entered), reference)
		object, _ = contract.resolve(schema).(map[string]any)
	}
	for _, combination := range []string{"allOf", "anyOf", "oneOf"} {
		alternatives, _ := object[combination].([]any)
		for _, alternative := range alternatives {
			contract.collectSchemaMembers(alternative, prefix, members, entered)
		}
	}
	if items, ok := object["items"]; ok {
		contract.collectSchemaMembers(items, prefix, members, entered)
	}
	properties, _ := object["properties"].(map[string]any)
	for name, property := range properties {
		members[prefix+name] = true
		contract.collectSchemaMembers(property, prefix+name+".", members, entered)
	}
}

func collectMembers(value any, prefix string, members map[string]bool) {
	switch value := value.(type) {
	case map[string]any:
		for name, member := range value {
			members[prefix+name] = true
			collectMembers(member, prefix+name+".", members)
		}
	case []any:
		for _, item := range value {
			collectMembers(item, prefix, members)
		}
	}
}

// decodeBrunoBody gives an unquoted variable a number and a quoted one a name that is
// valid for every member that the collection fills with a variable.
func decodeBrunoBody(body string) (any, error) {
	body = regexp.MustCompile(`"\{\{[^}]+\}\}"`).ReplaceAllString(body, `"example"`)
	value, err := jsonschema.UnmarshalJSON(strings.NewReader(brunoVariable.ReplaceAllString(body, "1")))
	if err != nil {
		return nil, fmt.Errorf("decode the body: %w", err)
	}
	return value, nil
}

// brunoEntries returns the names in a block such as params or variables.
func brunoEntries(source, block string) []string {
	var names []string
	inside := false
	for line := range strings.Lines(source) {
		line = strings.TrimRight(line, "\n")
		if match := brunoListEntry.FindStringSubmatch(line); match != nil && inside {
			names = append(names, match[1])
		} else if !strings.HasPrefix(line, "    ") {
			inside = line == "  "+block+":"
		}
	}
	return names
}

// brunoScope returns the API section or the scenario folder of a path. A scenario is
// the innermost folder with requests.
func brunoScope(path string) string {
	if strings.HasPrefix(path, brunoAPI) {
		return brunoAPI
	}
	return filepath.Dir(path)
}

func readBrunoSource(t *testing.T, name string) string {
	t.Helper()
	source, err := os.ReadFile(filepath.Join(brunoCollection, name))
	if err != nil {
		t.Fatal(err)
	}
	return string(source)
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
