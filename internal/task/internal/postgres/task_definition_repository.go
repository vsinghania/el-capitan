// Package postgres implements task catalog persistence using GORM.
package postgres

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/vsinghania/workflow-engine/internal/task"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type repository struct {
	database *gorm.DB
}

var _ task.IDefinitionRepository = (*repository)(nil)

// NewRepository constructs the task persistence adapter for application wiring.
// The caller owns the shared connection. Business callers use task.Service.
func NewRepository(database *gorm.DB) *repository {
	return &repository{database: database}
}

func (repository *repository) RegisterDefinitions(ctx context.Context, definitions []task.Definition) error {
	ordered := definitionsInLockOrder(definitions)
	return repository.database.WithContext(ctx).Transaction(func(transaction *gorm.DB) error {
		for _, definition := range ordered {
			if err := registerDefinition(transaction, definition); err != nil {
				return err
			}
		}
		return nil
	})
}

func definitionsInLockOrder(definitions []task.Definition) []task.Definition {
	// Concurrent catalogs must acquire overlapping type locks in the same order.
	ordered := slices.Clone(definitions)
	slices.SortFunc(ordered, func(left, right task.Definition) int {
		return strings.Compare(left.Type, right.Type)
	})
	return ordered
}

func registerDefinition(transaction *gorm.DB, definition task.Definition) error {
	record := definitionToRecord(definition)
	result := transaction.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "type"}},
		DoNothing: true,
	}).Create(&record)
	if result.Error != nil {
		return fmt.Errorf("insert task definition: %w", result.Error)
	}
	var existing definitionRecord
	result = transaction.Select("schema_hash").Where("type = ?", definition.Type).Take(&existing)
	if result.Error != nil {
		return fmt.Errorf("read registered task definition: %w", result.Error)
	}
	if existing.SchemaHash != record.SchemaHash {
		return fmt.Errorf("type %s: %w", definition.Type, task.ErrDefinitionConflict)
	}
	return nil
}
