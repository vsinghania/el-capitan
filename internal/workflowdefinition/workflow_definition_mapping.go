package workflowdefinition

import (
	"bytes"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"

	"github.com/vsinghania/workflow-engine/internal/platform/jsondocument"
)

var (
	ErrInvalidMapping   = errors.New("invalid workflow mapping")
	ErrMissingSource    = errors.New("mapping source document is missing")
	ErrMissingPath      = errors.New("mapping pointer path is missing")
	ErrInvalidTraversal = errors.New("mapping pointer cannot traverse the source")
)

type MappingSources struct {
	WorkflowInput []byte
	NodeOutputs   map[string][]byte
}

type mappingReference struct {
	node   string
	tokens []string
}

// ResolveMapping resolves bounded task input or workflow output JSON. The
// caller validates the resulting document against the applicable runtime schema.
func ResolveMapping(mapping Mapping, sources MappingSources, maxBytes int) ([]byte, error) {
	return ResolveMappingWithOutputs(mapping, sources.WorkflowInput, maxBytes, func(node string) ([]byte, error) {
		return sources.NodeOutputs[node], nil
	})
}

// ResolveMappingWithOutputs loads each referenced node output at most once.
// A loader error is returned unchanged so callers can classify storage failures.
func ResolveMappingWithOutputs(mapping Mapping, workflowInput []byte, maxBytes int, loadOutput func(string) ([]byte, error)) ([]byte, error) {
	if len(mapping) > MaxMappingBytes {
		return nil, ErrTooLarge
	}
	document, err := jsondocument.Decode(mapping)
	if err != nil {
		return nil, ErrInvalidMapping
	}
	decoded := make(map[string]any)
	encoder := mappingEncoder{limit: maxBytes, resolve: func(reference mappingReference) (any, error) {
		source, exists := decoded[reference.node]
		if !exists {
			raw := workflowInput
			if reference.node != "" {
				var err error
				raw, err = loadOutput(reference.node)
				if err != nil {
					return nil, err
				}
			}
			if len(raw) == 0 {
				return nil, ErrMissingSource
			}
			var err error
			source, err = jsondocument.Decode(raw)
			if err != nil {
				return nil, ErrInvalidTraversal
			}
			decoded[reference.node] = source
		}
		return reference.selectValue(source)
	}}
	if err := encoder.encode(document, 0, true); err != nil {
		return nil, err
	}
	return encoder.output.Bytes(), nil
}

type mappingEncoder struct {
	output  bytes.Buffer
	limit   int
	resolve func(mappingReference) (any, error)
}

func (encoder *mappingEncoder) write(value []byte) error {
	if len(value) > encoder.limit-encoder.output.Len() {
		return ErrTooLarge
	}
	_, _ = encoder.output.Write(value)
	return nil
}

func (encoder *mappingEncoder) encode(value any, depth int, interpret bool) error {
	if depth > 64 {
		return ErrTooLarge
	}
	switch value := value.(type) {
	case map[string]any:
		return encoder.encodeObject(value, depth, interpret)
	case []any:
		if err := encoder.write([]byte("[")); err != nil {
			return err
		}
		for index, element := range value {
			if index > 0 {
				if err := encoder.write([]byte(",")); err != nil {
					return err
				}
			}
			if err := encoder.encode(element, depth+1, interpret); err != nil {
				return err
			}
		}
		return encoder.write([]byte("]"))
	default:
		raw, err := json.Marshal(value)
		if err != nil {
			return ErrInvalidMapping
		}
		return encoder.write(raw)
	}
}

func (encoder *mappingEncoder) encodeObject(object map[string]any, depth int, interpret bool) error {
	if interpret {
		ref, hasRef := object["$ref"]
		literal, hasLiteral := object["$literal"]
		if hasRef || hasLiteral {
			if len(object) != 1 {
				return ErrInvalidMapping
			}
			if hasRef {
				reference, err := parseMappingReference(ref)
				if err != nil {
					return err
				}
				literal, err = encoder.resolve(reference)
				if err != nil {
					return err
				}
			}
			return encoder.encode(literal, depth, false)
		}
	}

	if err := encoder.write([]byte("{")); err != nil {
		return err
	}
	keys := make([]string, 0, len(object))
	for key := range object {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	for index, key := range keys {
		if index > 0 {
			if err := encoder.write([]byte(",")); err != nil {
				return err
			}
		}
		rawKey, _ := json.Marshal(key)
		if err := encoder.write(rawKey); err != nil {
			return err
		}
		if err := encoder.write([]byte(":")); err != nil {
			return err
		}
		if err := encoder.encode(object[key], depth+1, interpret); err != nil {
			return err
		}
	}
	return encoder.write([]byte("}"))
}

func parseMappingReference(value any) (mappingReference, error) {
	fields, ok := value.(map[string]any)
	if !ok {
		return mappingReference{}, ErrInvalidMapping
	}
	pointer, ok := fields["pointer"].(string)
	if !ok {
		return mappingReference{}, ErrInvalidMapping
	}
	var reference mappingReference
	switch fields["source"] {
	case "workflow_input":
		if len(fields) != 2 {
			return reference, ErrInvalidMapping
		}
	case "node_output":
		node, ok := fields["node"].(string)
		if !ok || node == "" || len(fields) != 3 {
			return reference, ErrInvalidMapping
		}
		reference.node = node
	default:
		return reference, ErrInvalidMapping
	}
	tokens, err := pointerTokens(pointer)
	reference.tokens = tokens
	return reference, err
}

func pointerTokens(pointer string) ([]string, error) {
	if pointer == "" {
		return nil, nil
	}
	path, ok := strings.CutPrefix(pointer, "/")
	if !ok {
		return nil, ErrInvalidMapping
	}
	tokens := strings.Split(path, "/")
	replacer := strings.NewReplacer("~1", "/", "~0", "~")
	for index, token := range tokens {
		for offset := 0; offset < len(token); offset++ {
			if token[offset] != '~' {
				continue
			}
			offset++
			if offset == len(token) || token[offset] != '0' && token[offset] != '1' {
				return nil, ErrInvalidMapping
			}
		}
		tokens[index] = replacer.Replace(token)
	}
	return tokens, nil
}

func (reference mappingReference) selectValue(source any) (any, error) {
	for _, token := range reference.tokens {
		switch value := source.(type) {
		case map[string]any:
			child, exists := value[token]
			if !exists {
				return nil, ErrMissingPath
			}
			source = child
		case []any:
			if token == "-" {
				return nil, ErrMissingPath
			}
			if token == "" || len(token) > 1 && token[0] == '0' || strings.IndexFunc(token, func(r rune) bool { return r < '0' || r > '9' }) >= 0 {
				return nil, ErrInvalidTraversal
			}
			position, err := strconv.ParseUint(token, 10, strconv.IntSize)
			if err != nil || position >= uint64(len(value)) {
				return nil, ErrMissingPath
			}
			source = value[position]
		default:
			return nil, ErrInvalidTraversal
		}
	}
	return source, nil
}
