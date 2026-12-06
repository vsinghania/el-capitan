package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/vsinghania/workflow-engine/internal/platform/jsondocument"
	"github.com/vsinghania/workflow-engine/internal/task"
)

const maxCatalogBytes = 8 * 1024 * 1024

type catalogDocument struct {
	Tasks []taskDefinitionDocument `json:"tasks"`
}

type taskDefinitionDocument struct {
	Type         string          `json:"type"`
	InputSchema  json.RawMessage `json:"input_schema"`
	OutputSchema json.RawMessage `json:"output_schema"`
	Policy       policyDocument  `json:"policy"`
}

// ReadCatalog translates bounded JSON configuration into domain values.
// Schema compilation and policy validation belong to the task service.
func ReadCatalog(reader io.Reader) ([]task.Definition, error) {
	document, err := decodeCatalog(reader)
	if err != nil {
		return nil, err
	}
	definitions := make([]task.Definition, 0, len(document.Tasks))
	for _, entry := range document.Tasks {
		policy, err := entry.Policy.toDomain()
		if err != nil {
			return nil, fmt.Errorf("task policy: %w", err)
		}

		definitions = append(definitions, task.Definition{
			Type:         entry.Type,
			InputSchema:  bytes.Clone(entry.InputSchema),
			OutputSchema: bytes.Clone(entry.OutputSchema),
			Policy:       policy,
		})
	}

	return definitions, nil
}

func decodeCatalog(reader io.Reader) (catalogDocument, error) {
	raw, err := io.ReadAll(io.LimitReader(reader, maxCatalogBytes+1))
	if err != nil {
		return catalogDocument{}, fmt.Errorf("read task catalog: %w", err)
	}

	if len(raw) > maxCatalogBytes {
		return catalogDocument{}, errors.New("task catalog exceeded 8 MiB")
	}

	if _, err := jsondocument.Decode(raw); err != nil {
		return catalogDocument{}, errors.New("task catalog must be one JSON document without duplicate keys")
	}

	var document catalogDocument
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&document); err != nil {
		return catalogDocument{}, errors.New("task catalog contains unknown fields or invalid field types")
	}

	if len(document.Tasks) == 0 || len(document.Tasks) > 100 {
		return catalogDocument{}, errors.New("task catalog must contain between 1 and 100 types")
	}

	return document, nil
}
