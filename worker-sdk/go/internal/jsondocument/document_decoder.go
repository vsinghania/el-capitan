// Package jsondocument provides strict JSON decoding for configuration boundaries.
package jsondocument

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"unicode/utf8"
)

// Decode rejects duplicate object keys and bounds nesting. UseNumber
// preserves numeric tokens so schema fingerprints never round large integers.
func Decode(raw []byte) (any, error) {
	return DecodeWithDepth(raw, 64)
}

// DecodeWithDepth allows wire envelopes to carry a document at its own depth limit.
func DecodeWithDepth(raw []byte, maxDepth int) (any, error) {
	if !utf8.Valid(raw) {
		return nil, errors.New("JSON must contain valid UTF-8")
	}

	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()

	document, err := readValue(decoder, 0, maxDepth)
	if err != nil {
		return nil, err
	}

	if _, err := decoder.Token(); err != io.EOF {
		return nil, errors.New("expected one JSON document")
	}

	return document, nil
}

// Canonicalize normalizes object keys, whitespace and escaping while preserving
// array order and numeric tokens. It is shared only by JSON boundary adapters.
func Canonicalize(raw []byte) ([]byte, error) {
	document, err := Decode(raw)
	if err != nil {
		return nil, err
	}
	return json.Marshal(document)
}

func readValue(decoder *json.Decoder, depth, maxDepth int) (any, error) {
	if depth > maxDepth {
		return nil, errors.New("JSON nesting exceeded the allowed depth")
	}

	token, err := decoder.Token()
	if err != nil {
		return nil, err
	}

	delimiter, isDelimiter := token.(json.Delim)
	if !isDelimiter {
		return token, nil
	}

	switch delimiter {
	case '{':
		return readObject(decoder, depth, maxDepth)
	case '[':
		return readArray(decoder, depth, maxDepth)
	default:
		return nil, errors.New("unexpected JSON delimiter")
	}
}

func readObject(decoder *json.Decoder, depth, maxDepth int) (map[string]any, error) {
	object := make(map[string]any)

	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return nil, err
		}

		key, ok := token.(string)
		if !ok {
			return nil, errors.New("expected an object key")
		}

		if _, exists := object[key]; exists {
			return nil, errors.New("duplicate object key")
		}

		value, err := readValue(decoder, depth+1, maxDepth)
		if err != nil {
			return nil, err
		}

		object[key] = value
	}

	if _, err := decoder.Token(); err != nil {
		return nil, err
	}

	return object, nil
}

func readArray(decoder *json.Decoder, depth, maxDepth int) ([]any, error) {
	values := make([]any, 0)

	for decoder.More() {
		value, err := readValue(decoder, depth+1, maxDepth)
		if err != nil {
			return nil, err
		}

		values = append(values, value)
	}

	if _, err := decoder.Token(); err != nil {
		return nil, err
	}

	return values, nil
}
