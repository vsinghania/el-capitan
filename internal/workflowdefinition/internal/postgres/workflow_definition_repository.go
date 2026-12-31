// Package postgres stores tenant-private workflow definition versions.
package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	platformpostgres "github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/tenant/admission"
	"github.com/vsinghania/el-capitan/internal/workflowdefinition"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type repository struct {
	database *gorm.DB
}

func NewRepository(database *gorm.DB) workflowdefinition.IDefinitionRepository {
	return &repository{database: database}
}

func (repository *repository) FindRegistration(ctx context.Context, owner tenant.TenantContext, key string) (workflowdefinition.RegisteredVersion, bool, error) {
	var row versionView
	result := repository.versionViews(ctx, owner).Select("v.id, v.workflow_definition_id, v.version, v.content_hash, v.registration_fingerprint, v.created_at, d.name, d.display_name").
		Where("v.registration_key = ?", key).Take(&row)
	if errors.Is(result.Error, gorm.ErrRecordNotFound) {
		return workflowdefinition.RegisteredVersion{}, false, nil
	}
	if result.Error != nil {
		return workflowdefinition.RegisteredVersion{}, false, persistenceError("find workflow registration", result.Error)
	}
	return workflowdefinition.RegisteredVersion{Summary: row.summary(), Fingerprint: row.Record.RegistrationFingerprint}, true, nil
}

func (repository *repository) Register(ctx context.Context, owner tenant.TenantContext, registration workflowdefinition.Registration) (workflowdefinition.VersionSummary, error) {
	version := registration.Version
	record := versionRecord{
		ID: version.ID, TenantID: owner.TenantID, InputSchema: string(version.InputSchema),
		OutputSchema: string(version.OutputSchema), OutputMapping: string(version.Output),
		ContentHash: version.ContentHash, RegistrationKey: registration.Key, RegistrationFingerprint: registration.Fingerprint,
	}
	nodes, edges, err := graphRecords(owner.TenantID, version)
	if err != nil {
		return workflowdefinition.VersionSummary{}, err
	}
	var displayName *string
	err = repository.database.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := admission.RequireActive(tx, owner.TenantID); err != nil {
			return err
		}
		var err error
		if displayName, err = allocateVersion(tx, registration, &record); err != nil {
			return err
		}
		result := tx.Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "tenant_id"}, {Name: "registration_key"}},
			DoNothing: true,
		}).Create(&record)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected == 0 {
			return workflowdefinition.ErrRegistrationConflict
		}
		if err := tx.Create(&nodes).Error; err != nil {
			return err
		}
		if len(edges) == 0 {
			return nil
		}
		return tx.Create(&edges).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return workflowdefinition.VersionSummary{}, persistenceError("register workflow definition", err)
	}
	return record.summary(version.Name, displayName), nil
}

// allocateVersion assigns the next version and returns the current display name.
func allocateVersion(tx *gorm.DB, registration workflowdefinition.Registration, record *versionRecord) (*string, error) {
	if err := tx.Exec(`
		INSERT INTO workflow_definitions (id, tenant_id, name)
		VALUES (?, ?, ?)
		ON CONFLICT (tenant_id, name) DO NOTHING
	`, registration.DefinitionID, record.TenantID, registration.Version.Name).Error; err != nil {
		return nil, err
	}
	var displayName *string
	// The update owns the logical row lock until the entire DAG commits.
	err := tx.Raw(`
		UPDATE workflow_definitions
		SET latest_version = latest_version + 1,
			display_name = CASE WHEN ? THEN NULLIF(?, '') ELSE display_name END,
			updated_at = clock_timestamp()
		WHERE tenant_id = ? AND name = ?
		RETURNING id, latest_version, display_name
	`, registration.DisplayName.Supplied(), registration.DisplayName.Name(), record.TenantID, registration.Version.Name).
		Row().Scan(&record.WorkflowDefinitionID, &record.Version, &displayName)
	return displayName, err
}

// UpdateDefinition sets one column, so a concurrent registration keeps its version.
func (repository *repository) UpdateDefinition(ctx context.Context, owner tenant.TenantContext, update workflowdefinition.DefinitionUpdate) (workflowdefinition.Definition, error) {
	var definition workflowdefinition.Definition
	err := repository.database.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := admission.RequireActive(tx, owner.TenantID); err != nil {
			return err
		}
		result := tx.Raw(`
			UPDATE workflow_definitions
			SET display_name = NULLIF(?, ''), updated_at = clock_timestamp()
			WHERE tenant_id = ? AND name = ?
			RETURNING id, name, COALESCE(display_name, '') AS display_name, latest_version
		`, update.DisplayName.Name(), owner.TenantID, update.Name).Scan(&definition)
		if result.Error == nil && result.RowsAffected == 0 {
			return workflowdefinition.ErrNotFound
		}
		return result.Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return workflowdefinition.Definition{}, persistenceError("update workflow definition", err)
	}
	return definition, nil
}

func graphRecords(owner tenant.TenantID, version workflowdefinition.Version) ([]nodeRecord, []edgeRecord, error) {
	ids := make(map[string]string, len(version.Nodes))
	nodes := make([]nodeRecord, 0, len(version.Nodes))
	for _, node := range version.Nodes {
		policy, err := json.Marshal(node.Policy.Contract())
		if err != nil {
			return nil, nil, err
		}
		ids[node.Key] = node.ID
		nodes = append(nodes, nodeRecord{
			ID: node.ID, TenantID: owner, WorkflowDefinitionVersionID: version.ID,
			NodeKey: node.Key, Kind: node.Kind, DefinitionOwnerID: node.DefinitionOwner,
			TaskDefinitionVersionID: node.DefinitionVersionID, InputMapping: string(node.Input),
			ExecutionPolicyOverrides: string(policy),
		})
	}
	var edges []edgeRecord
	for _, node := range version.Nodes {
		for _, predecessor := range node.DependsOn {
			edges = append(edges, edgeRecord{
				TenantID: owner, WorkflowDefinitionVersionID: version.ID,
				PredecessorNodeID: ids[predecessor], SuccessorNodeID: node.ID,
			})
		}
	}
	return nodes, edges, nil
}

func (repository *repository) ListDefinitions(ctx context.Context, owner tenant.TenantContext, query workflowdefinition.DefinitionQuery) ([]workflowdefinition.Definition, error) {
	var items []workflowdefinition.Definition
	result := repository.database.WithContext(ctx).Table("workflow_definitions").Select("id, name, COALESCE(display_name, '') AS display_name, latest_version").
		Where("tenant_id = ? AND name > ?", owner.TenantID, query.AfterName).Order("name").Limit(query.Limit).Find(&items)
	if result.Error != nil {
		return nil, persistenceError("list workflow definitions", result.Error)
	}
	return items, nil
}

func (repository *repository) ListVersions(ctx context.Context, owner tenant.TenantContext, query workflowdefinition.VersionQuery) ([]workflowdefinition.VersionSummary, error) {
	var definition struct{ ID string }
	if err := repository.database.WithContext(ctx).Table("workflow_definitions").Select("id").
		Where("tenant_id = ? AND name = ?", owner.TenantID, query.Name).Take(&definition).Error; err != nil {
		return nil, persistenceError("find workflow definition for version list", err)
	}
	var items []workflowdefinition.VersionSummary
	result := repository.versionViews(ctx, owner).Select("v.id, v.workflow_definition_id, v.version, v.content_hash, v.created_at, d.name, COALESCE(d.display_name, '') AS display_name").
		Where("v.workflow_definition_id = ? AND v.version > ?", definition.ID, query.AfterVersion).
		Order("v.version").Limit(query.Limit).Find(&items)
	if result.Error != nil {
		return nil, persistenceError("list workflow definition versions", result.Error)
	}
	return items, nil
}

func (repository *repository) GetVersion(ctx context.Context, owner tenant.TenantContext, name string, version int64) (workflowdefinition.Version, error) {
	return repository.loadVersion(ctx, owner, repository.versionViews(ctx, owner).Where("d.name = ? AND v.version = ?", name, version))
}

func (repository *repository) GetLatestVersion(ctx context.Context, owner tenant.TenantContext, name string) (workflowdefinition.Version, error) {
	// Registration advances latest_version in the transaction that publishes the graph.
	return repository.loadVersion(ctx, owner, repository.versionViews(ctx, owner).Where("d.name = ? AND v.version = d.latest_version", name))
}

func (repository *repository) loadVersion(ctx context.Context, owner tenant.TenantContext, selected *gorm.DB) (workflowdefinition.Version, error) {
	var row versionView
	if err := selected.Take(&row).Error; err != nil {
		return workflowdefinition.Version{}, persistenceError("get workflow definition version", err)
	}
	// Every graph row is published in the same transaction and remains immutable.
	nodes, err := repository.loadNodes(ctx, owner.TenantID, row.Record.ID)
	if err != nil {
		return workflowdefinition.Version{}, persistenceError("load workflow graph", err)
	}
	return workflowdefinition.Version{
		VersionSummary: row.summary(),
		ValidatedSpec: workflowdefinition.ValidatedSpec{
			InputSchema: []byte(row.Record.InputSchema), OutputSchema: []byte(row.Record.OutputSchema),
			Output: workflowdefinition.Mapping(row.Record.OutputMapping), Nodes: nodes,
		},
	}, nil
}

func (repository *repository) versionViews(ctx context.Context, owner tenant.TenantContext) *gorm.DB {
	return repository.database.WithContext(ctx).Table("workflow_definition_versions v").
		Select("v.*, d.name, d.display_name").Joins("JOIN workflow_definitions d ON d.tenant_id = v.tenant_id AND d.id = v.workflow_definition_id").
		Where("v.tenant_id = ?", owner.TenantID)
}

func (repository *repository) loadNodes(ctx context.Context, owner tenant.TenantID, versionID string) ([]workflowdefinition.Node, error) {
	var rows []nodeView
	if err := repository.database.WithContext(ctx).Raw(`
		SELECT n.*, d.name AS task_name, t.version AS task_version, t.content_hash AS task_content_hash
		FROM workflow_definition_nodes n
		JOIN task_definition_versions t ON t.tenant_id = n.definition_owner_id AND t.id = n.task_definition_version_id
		JOIN task_definitions d ON d.tenant_id = t.tenant_id AND d.id = t.task_definition_id
		WHERE n.tenant_id = ? AND n.workflow_definition_version_id = ?
		ORDER BY n.node_key
	`, owner, versionID).Scan(&rows).Error; err != nil {
		return nil, err
	}
	var edges []edgeRecord
	if err := repository.database.WithContext(ctx).
		Where("tenant_id = ? AND workflow_definition_version_id = ?", owner, versionID).Find(&edges).Error; err != nil {
		return nil, err
	}

	nodes := make([]workflowdefinition.Node, 0, len(rows))
	indexByID := make(map[string]int, len(rows))
	for _, row := range rows {
		node, err := row.node()
		if err != nil {
			return nil, err
		}
		indexByID[node.ID] = len(nodes)
		nodes = append(nodes, node)
	}
	for _, edge := range edges {
		predecessor := nodes[indexByID[edge.PredecessorNodeID]].Key
		successor := &nodes[indexByID[edge.SuccessorNodeID]]
		successor.DependsOn = append(successor.DependsOn, predecessor)
	}
	for index := range nodes {
		slices.Sort(nodes[index].DependsOn)
	}
	return nodes, nil
}

func persistenceError(operation string, err error) error {
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return workflowdefinition.ErrNotFound
	}
	if platformpostgres.IsUnavailable(err) {
		return fmt.Errorf("%s: %w: %w", operation, workflowdefinition.ErrUnavailable, err)
	}
	return fmt.Errorf("%s: %w", operation, err)
}
