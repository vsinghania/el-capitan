package elcapitan

import (
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"regexp"
	"slices"
	"unicode/utf8"

	"github.com/vsinghania/el-capitan/sdk/go/internal/jsondocument"
)

type responseShape struct {
	reference                string
	types, required, values  []string
	fields                   map[string]responseShape
	items                    *responseShape
	allOf                    []responseShape
	pattern, excludedPattern *regexp.Regexp
	minInteger, maxInteger   *int64
	minLength, maxLength     int
	maxItems                 int

	// A value that matches condition must match consequence, and any other value
	// must match alternative. A nil branch accepts everything.
	condition, consequence, alternative *responseShape
}

var errInvalidPublicResponse = errors.New("invalid engine API success response")

// decodePublicResponse checks the canonical response shape before decoding
// the SDK model. Unknown fields are accepted for additive compatibility.
func decodePublicResponse(body []byte, destination any) error {
	name := publicResponseName(destination)
	if name == "" {
		return errInvalidPublicResponse
	}
	// The HTTP envelope may wrap a document at the application's own depth limit.
	value, err := jsondocument.DecodeWithDepth(body, 72)
	if err != nil || !publicResponseShapes[name].valid(value) {
		return errInvalidPublicResponse
	}
	// Case-sensitive binding ensures an unrecognized field cannot overwrite
	// the canonical field that was validated above.
	if err := jsonv2.Unmarshal(body, destination); err != nil {
		return errInvalidPublicResponse
	}
	return nil
}

func (shape responseShape) valid(value any) bool {
	if shape.reference != "" && !publicResponseShapes[shape.reference].valid(value) {
		return false
	}
	for _, member := range shape.allOf {
		if !member.valid(value) {
			return false
		}
	}
	if !shape.validCondition(value) {
		return false
	}
	if len(shape.types) > 0 && !slices.Contains(shape.types, responseValueType(value)) {
		return false
	}
	if len(shape.values) > 0 {
		text, ok := value.(string)
		if !ok || !slices.Contains(shape.values, text) {
			return false
		}
	}
	switch item := value.(type) {
	case map[string]any:
		return shape.validObject(item)
	case []any:
		return shape.validArray(item)
	case string:
		return shape.validString(item)
	case json.Number:
		if slices.Contains(shape.types, "integer") {
			integer, err := item.Int64()
			return err == nil && (shape.minInteger == nil || integer >= *shape.minInteger) &&
				(shape.maxInteger == nil || integer <= *shape.maxInteger)
		}
	}
	return true
}

func (shape responseShape) validCondition(value any) bool {
	if shape.condition == nil {
		return true
	}
	branch := shape.alternative
	if shape.condition.valid(value) {
		branch = shape.consequence
	}
	return branch == nil || branch.valid(value)
}

func (shape responseShape) validObject(object map[string]any) bool {
	for _, key := range shape.required {
		if _, exists := object[key]; !exists {
			return false
		}
	}
	for key, field := range shape.fields {
		if value, exists := object[key]; exists && !field.valid(value) {
			return false
		}
	}
	return true
}

func (shape responseShape) validArray(items []any) bool {
	if shape.maxItems > 0 && len(items) > shape.maxItems {
		return false
	}
	if shape.items != nil {
		for _, item := range items {
			if !shape.items.valid(item) {
				return false
			}
		}
	}
	return true
}

func (shape responseShape) validString(value string) bool {
	length := utf8.RuneCountInString(value)
	return length >= shape.minLength && (shape.maxLength == 0 || length <= shape.maxLength) &&
		(shape.pattern == nil || shape.pattern.MatchString(value)) &&
		(shape.excludedPattern == nil || !shape.excludedPattern.MatchString(value))
}

func responseValueType(value any) string {
	switch value.(type) {
	case nil:
		return "null"
	case map[string]any:
		return "object"
	case []any:
		return "array"
	case string:
		return "string"
	case bool:
		return "boolean"
	case json.Number:
		// Integer syntax and range are checked for fields with this type.
		return "integer"
	default:
		return ""
	}
}
