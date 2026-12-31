package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log/slog"
	"os"
	"time"

	"github.com/vsinghania/el-capitan/internal/authentication"
	authenticationServiceFactory "github.com/vsinghania/el-capitan/internal/authentication/factory"
	"github.com/vsinghania/el-capitan/internal/config"
	"github.com/vsinghania/el-capitan/internal/displayname"
	"github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/provisioning"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	taskDefinitionServiceFactory "github.com/vsinghania/el-capitan/internal/taskdefinition/factory"
	"github.com/vsinghania/el-capitan/internal/tenant"
	tenantServiceFactory "github.com/vsinghania/el-capitan/internal/tenant/factory"
)

type adminCommand struct {
	resource       string
	action         string
	id             string
	name           string
	keyID          string
	expiresAt      *time.Time
	limit          int
	after          string
	afterVersion   int64
	version        int64
	file           string
	idempotencyKey string
	initialKeyName string
	// canReadBrokerCredentials applies to the key that the command creates.
	canReadBrokerCredentials bool
	displayName              *string
	clearDisplayName         bool
}

const usage = "usage: el-capitan migrate|check|serve|tenant|api-key|operator-key|global-definition|builtin"

func parseAdminCommand(arguments []string) (adminCommand, error) {
	if len(arguments) < 2 {
		return adminCommand{}, errors.New(usage)
	}

	command := adminCommand{resource: arguments[0], action: arguments[1]}
	flags := flag.NewFlagSet(command.resource+" "+command.action, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	var expiration string
	switch command.resource + " " + command.action {
	case "tenant create":
		flags.StringVar(&command.name, "name", "", "")
		flags.StringVar(&command.initialKeyName, "initial-api-key-name", "", "")
		flags.BoolVar(&command.canReadBrokerCredentials, "initial-api-key-can-read-broker-credentials", false, "")
		flags.StringVar(&command.idempotencyKey, "idempotency-key", "", "")
	case "operator-key create", "api-key create":
		flags.StringVar(&command.name, "name", "", "")
		flags.StringVar(&expiration, "expires-at", "", "")
		if command.resource == "api-key" {
			flags.StringVar(&command.id, "tenant-id", "", "")
			flags.BoolVar(&command.canReadBrokerCredentials, "can-read-broker-credentials", false, "")
		}
	case "tenant list", "operator-key list", "api-key list":
		flags.IntVar(&command.limit, "limit", 0, "")
		flags.StringVar(&command.after, "after", "", "")
		if command.resource == "api-key" {
			flags.StringVar(&command.id, "tenant-id", "", "")
		}
	case "tenant get":
		flags.StringVar(&command.id, "tenant-id", "", "")
	case "api-key revoke", "operator-key revoke":
		flags.StringVar(&command.keyID, "key-id", "", "")
	case "global-definition register":
		flags.StringVar(&command.file, "file", "", "")
		flags.StringVar(&command.idempotencyKey, "idempotency-key", "", "")
	case "global-definition list":
		flags.IntVar(&command.limit, "limit", 0, "")
		flags.StringVar(&command.after, "after-name", "", "")
	case "global-definition versions":
		flags.StringVar(&command.name, "name", "", "")
		flags.IntVar(&command.limit, "limit", 0, "")
		flags.Int64Var(&command.afterVersion, "after-version", 0, "")
	case "global-definition get":
		flags.StringVar(&command.name, "name", "", "")
		flags.Int64Var(&command.version, "version", 0, "")
	case "global-definition update":
		flags.StringVar(&command.name, "name", "", "")
		flags.Func("display-name", "", func(value string) error {
			command.displayName = &value
			return nil
		})
		flags.BoolVar(&command.clearDisplayName, "clear-display-name", false, "")
	case "builtin install":
	default:
		return adminCommand{}, errors.New(usage)
	}
	if err := flags.Parse(arguments[2:]); err != nil || flags.NArg() != 0 {
		return adminCommand{}, errors.New("usage: invalid administrative command flags")
	}
	if expiration != "" {
		expiresAt, err := time.Parse(time.RFC3339Nano, expiration)
		if err != nil {
			return adminCommand{}, errors.New("expires-at must be an RFC3339 timestamp")
		}
		command.expiresAt = &expiresAt
	}
	return command, nil
}

func runAdministration(ctx context.Context, configuration config.Config, command adminCommand, output io.Writer) error {
	var broker *config.Provisioning
	timeout := configuration.DatabaseTimeout
	if command.provisionsTenant() {
		var err error
		if broker, err = config.LoadProvisioning(); err != nil {
			return &commandError{message: err.Error(), cause: err}
		}
		if broker != nil {
			timeout += broker.Timeout
		}
	}
	operation, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	database, err := openReadyDatabase(operation, databaseOptions(configuration))
	if err != nil {
		return err
	}
	defer database.Close()
	result, err := command.execute(operation, database, configuration, broker)
	if err != nil {
		return safeAdministrationError(err)
	}
	if result != nil {
		if err := json.NewEncoder(output).Encode(result); err != nil {
			return &commandError{message: "administrative response could not be written", cause: err}
		}
	}
	slog.InfoContext(ctx, "administrative command completed", "resource", command.resource, "operation", command.action)
	return nil
}

func (command adminCommand) displayNameChange() (displayname.Change, error) {
	if (command.displayName != nil) == command.clearDisplayName {
		return displayname.Change{}, errDisplayNameChange
	}
	if command.clearDisplayName {
		return displayname.Clear(), nil
	}
	return displayname.Set(*command.displayName)
}

func (command adminCommand) provisionsTenant() bool {
	return command.resource == "tenant" && command.action == "create"
}

func (command adminCommand) execute(ctx context.Context, database *postgres.Database, configuration config.Config, broker *config.Provisioning) (any, error) {
	if command.provisionsTenant() {
		service, err := buildProvisioningService(database, broker, configuration.PolicyLimits)
		if err != nil {
			return nil, err
		}
		created, err := service.CreateTenant(ctx, provisioning.CreateRequest{
			IdempotencyKey: command.idempotencyKey, Name: command.name, InitialKeyName: command.initialKeyName,
			InitialKeyCanReadBrokerCredentials: command.canReadBrokerCredentials,
		})
		return toCLICreatedTenant(created), err
	}
	switch command.resource {
	case "tenant":
		service, err := tenantServiceFactory.NewPostgresService(database)
		if err != nil {
			return nil, err
		}
		return command.manageTenants(ctx, service)
	case "api-key", "operator-key":
		service, err := authenticationServiceFactory.NewPostgresService(database)
		if err != nil {
			return nil, err
		}
		return command.manageCredentials(ctx, service)
	default:
		service, err := taskDefinitionServiceFactory.NewPostgresService(database, taskdefinition.Options{
			Defaults: configuration.DefinitionPolicyDefaults, Limits: configuration.PolicyLimits,
		})
		if err != nil {
			return nil, err
		}
		return manageGlobalDefinitions(ctx, command, service)
	}
}

func (command adminCommand) manageTenants(ctx context.Context, service tenant.IService) (any, error) {
	switch command.action {
	case "get":
		value, err := service.Get(ctx, tenant.TenantID(command.id))
		return toCLITenant(value), err
	default:
		page, err := service.List(ctx, tenant.Query{After: tenant.TenantID(command.after), Limit: command.limit})
		items := make([]cliTenant, 0, len(page.Items))
		for _, item := range page.Items {
			items = append(items, toCLITenant(item))
		}
		return cliPage[cliTenant]{Items: items, NextAfter: string(page.NextAfter)}, err
	}
}

func (command adminCommand) manageCredentials(ctx context.Context, service *authentication.Service) (any, error) {
	request := authentication.CreateKeyRequest{
		Name: command.name, ExpiresAt: command.expiresAt, CanReadBrokerCredentials: command.canReadBrokerCredentials,
	}
	query := authentication.KeyQuery{After: command.after, Limit: command.limit}
	switch command.resource + " " + command.action {
	case "api-key create":
		issued, err := service.CreateTenantKey(ctx, tenant.TenantID(command.id), request)
		return cliIssuedKey{cliKey: cliKey(issued.Metadata), APIKey: issued.Token}, err
	case "operator-key create":
		issued, err := service.CreateOperatorKey(ctx, request)
		return cliIssuedKey{cliKey: cliKey(issued.Metadata), APIKey: issued.Token}, err
	case "api-key list":
		page, err := service.ListTenantKeys(ctx, tenant.TenantID(command.id), query)
		return cliKeys(page), err
	case "operator-key list":
		page, err := service.ListOperatorKeys(ctx, query)
		return cliKeys(page), err
	case "api-key revoke":
		return nil, service.RevokeTenantKeyByID(ctx, tenant.APIKeyID(command.keyID))
	default:
		return nil, service.RevokeOperatorKey(ctx, authentication.OperatorKeyID(command.keyID))
	}
}

func safeAdministrationError(err error) error {
	for _, public := range []error{
		tenant.ErrInvalid, tenant.ErrNotFound, tenant.ErrNameTaken, tenant.ErrUnavailable, tenant.ErrProvisioning,
		provisioning.ErrInvalid, provisioning.ErrIdempotencyConflict, provisioning.ErrUnavailable, provisioning.ErrInProgress,
		provisioning.ErrAttemptLost, provisioning.ErrBrokerNotConfigured, provisioning.ErrBrokerUnavailable,
		provisioning.ErrWorkerQueuePolicy,
		authentication.ErrInvalid, authentication.ErrNotFound, authentication.ErrUnavailable,
		taskdefinition.ErrInvalidRequest, taskdefinition.ErrInvalidSchema, taskdefinition.ErrSchemaTooLarge,
		taskdefinition.ErrNotFound, taskdefinition.ErrRegistrationConflict, taskdefinition.ErrUnexpectedVersion, taskdefinition.ErrUnavailable,
		displayname.ErrInvalid, errDisplayNameChange, errInvalidDefinitionFile, taskpolicy.ErrInvalidPolicy,
	} {
		if errors.Is(err, public) {
			return &commandError{message: public.Error(), cause: err}
		}
	}
	return &commandError{message: "administrative command failed", cause: err}
}

func runAdminCLI(ctx context.Context, arguments []string) error {
	command, err := parseAdminCommand(arguments)
	if err != nil {
		return err
	}
	configuration, err := config.Load()
	if err != nil {
		return &commandError{message: err.Error(), cause: err}
	}
	return runAdministration(ctx, configuration, command, os.Stdout)
}
