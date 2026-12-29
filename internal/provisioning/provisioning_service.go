package provisioning

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/vsinghania/el-capitan/internal/authentication"
	"github.com/vsinghania/el-capitan/internal/platform/identity"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

const (
	// leaseMargin separates the end of an attempt's broker calls from the time
	// another attempt may start.
	leaseMargin    = 10 * time.Second
	releaseTimeout = 2 * time.Second
)

// Dependencies may omit Broker and Cipher together. The service then replays
// completed creations and rejects everything else.
type Dependencies struct {
	Repository       IProvisioningRepository
	Broker           IBrokerAdministrator
	Cipher           ICredentialCipher
	NewID            func() string
	GeneratePassword func() string
}

// Options bounds the work of one attempt after its reservation.
type Options struct {
	BrokerTimeout time.Duration
}

type provisioningService struct {
	dependencies Dependencies
	options      Options
}

func NewService(dependencies Dependencies, options Options) (IService, error) {
	if dependencies.Repository == nil || dependencies.NewID == nil || dependencies.GeneratePassword == nil {
		return nil, errors.New("provisioning requires storage and credential generation")
	}
	if (dependencies.Broker == nil) != (dependencies.Cipher == nil) {
		return nil, errors.New("provisioning requires broker administration and a credential cipher together")
	}
	if dependencies.Broker != nil && options.BrokerTimeout <= 0 {
		return nil, errors.New("provisioning requires a positive broker timeout")
	}
	return &provisioningService{dependencies: dependencies, options: options}, nil
}

func (service *provisioningService) CreateTenant(ctx context.Context, request CreateRequest) (CreatedTenant, error) {
	if request.InitialKeyName == "" {
		request.InitialKeyName = DefaultInitialKeyName
	}
	if !identity.ValidIdempotencyKey(request.IdempotencyKey) || !tenant.ValidName(request.Name) ||
		!authentication.ValidKeyName(request.InitialKeyName) {
		return CreatedTenant{}, ErrInvalid
	}
	if service.dependencies.Broker == nil {
		return service.replayCreation(ctx, request)
	}
	id := tenant.TenantID(service.dependencies.NewID())
	if !id.Valid() || id == tenant.SystemID || id == tenant.MigrationID {
		return CreatedTenant{}, errors.New("tenant ID generator returned an invalid ID")
	}
	reservation, err := service.newReservation(id)
	if err != nil {
		return CreatedTenant{}, err
	}
	attempt, existing, completed, err := service.dependencies.Repository.BeginCreation(ctx, CreationReservation{
		Reservation:    reservation,
		IdempotencyKey: request.IdempotencyKey,
		Fingerprint:    request.fingerprint(),
		Name:           request.Name,
	})
	if err != nil || completed {
		return existing, err
	}
	created, err := service.finishCreation(ctx, attempt, request.InitialKeyName)
	if err != nil {
		return CreatedTenant{}, service.abandon(ctx, attempt, "tenant creation", err)
	}
	return created, nil
}

// replayCreation serves completed creations while broker provisioning is not
// configured. Nothing is reserved for a new request.
func (service *provisioningService) replayCreation(ctx context.Context, request CreateRequest) (CreatedTenant, error) {
	existing, found, err := service.dependencies.Repository.FindCreation(ctx, request.IdempotencyKey, request.fingerprint())
	if err == nil && !found {
		err = ErrBrokerNotConfigured
	}
	return existing, err
}

func (service *provisioningService) finishCreation(ctx context.Context, attempt Attempt, initialKeyName string) (CreatedTenant, error) {
	ctx, cancel := service.brokerContext(ctx)
	defer cancel()
	if err := service.dependencies.Broker.CheckWorkerQueuePolicy(ctx, attempt.TenantID); err != nil {
		return CreatedTenant{}, err
	}
	password, err := service.applyBrokerUser(ctx, attempt)
	if err != nil {
		return CreatedTenant{}, err
	}
	activated, issued, err := service.dependencies.Repository.CompleteCreation(ctx, attempt, initialKeyName)
	if err != nil {
		return CreatedTenant{}, err
	}
	return CreatedTenant{
		Tenant:       activated,
		Created:      true,
		InitialKeyID: issued.Metadata.ID,
		APIKey:       issued.Token,
		BrokerURL:    service.dependencies.Broker.WorkerURL(attempt.Username, password),
	}, nil
}

func (service *provisioningService) RotateBrokerCredentials(ctx context.Context, id tenant.TenantID) (string, error) {
	if !(tenant.TenantContext{TenantID: id}).ValidExecutionTenant() {
		return "", ErrInvalid
	}
	if service.dependencies.Broker == nil {
		return "", ErrBrokerNotConfigured
	}
	reservation, err := service.newReservation(id)
	if err != nil {
		return "", err
	}
	attempt, err := service.dependencies.Repository.BeginRotation(ctx, reservation)
	if err != nil {
		return "", err
	}
	password, err := service.finishRotation(ctx, attempt)
	if err != nil {
		return "", service.abandon(ctx, attempt, "broker credential rotation", err)
	}
	return service.dependencies.Broker.WorkerURL(attempt.Username, password), nil
}

// finishRotation closes connections because RabbitMQ keeps them open after their
// user's password changes.
func (service *provisioningService) finishRotation(ctx context.Context, attempt Attempt) (string, error) {
	ctx, cancel := service.brokerContext(ctx)
	defer cancel()
	password, err := service.applyBrokerUser(ctx, attempt)
	if err != nil {
		return "", err
	}
	if err := service.dependencies.Broker.CloseConnections(ctx, attempt.Username); err != nil {
		return "", err
	}
	return password, service.dependencies.Repository.CompleteRotation(ctx, attempt)
}

// brokerContext ends well before the attempt's lease, so two attempts never
// write to the broker together.
func (service *provisioningService) brokerContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, service.options.BrokerTimeout)
}

func (service *provisioningService) newReservation(id tenant.TenantID) (Reservation, error) {
	sealed, err := service.dependencies.Cipher.Seal(id, service.dependencies.GeneratePassword())
	if err != nil {
		return Reservation{}, err
	}
	return Reservation{
		Attempt: Attempt{
			ID: service.dependencies.NewID(), TenantID: id, Username: brokerUsername(id), SealedPassword: sealed,
		},
		Lease: service.options.BrokerTimeout + leaseMargin,
	}, nil
}

// applyBrokerUser holds no transaction while it calls the broker.
func (service *provisioningService) applyBrokerUser(ctx context.Context, attempt Attempt) (string, error) {
	if err := service.claimUsername(ctx, attempt); err != nil {
		return "", err
	}
	password, err := service.pendingPassword(ctx, attempt)
	if err != nil {
		return "", err
	}
	return password, service.dependencies.Broker.ApplyUser(ctx, BrokerUser{
		TenantID: attempt.TenantID, Username: attempt.Username, Password: password,
	})
}

func (service *provisioningService) claimUsername(ctx context.Context, attempt Attempt) error {
	if attempt.Claimed {
		return nil
	}
	exists, err := service.dependencies.Broker.UserExists(ctx, attempt.Username)
	if err != nil {
		return err
	}
	if exists {
		return ErrBrokerUserConflict
	}
	return service.dependencies.Repository.ClaimUsername(ctx, attempt)
}

// pendingPassword replaces a password that a changed encryption key made
// unreadable. No caller can have received it.
func (service *provisioningService) pendingPassword(ctx context.Context, attempt Attempt) (string, error) {
	password, err := service.dependencies.Cipher.Open(attempt.TenantID, attempt.SealedPassword)
	if !errors.Is(err, ErrUnreadableCredential) {
		return password, err
	}
	password = service.dependencies.GeneratePassword()
	attempt.SealedPassword, err = service.dependencies.Cipher.Seal(attempt.TenantID, password)
	if err != nil {
		return "", err
	}
	return password, service.dependencies.Repository.ReplacePassword(ctx, attempt)
}

// abandon lets the next request resume at once. If the release fails, the lease
// still ends by itself.
func (service *provisioningService) abandon(ctx context.Context, attempt Attempt, operation string, cause error) error {
	release, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
	defer cancel()
	if err := service.dependencies.Repository.ReleaseAttempt(release, attempt); err != nil {
		slog.WarnContext(ctx, "provisioning lease release failed", "tenant_id", attempt.TenantID, "error", err)
	}
	slog.WarnContext(ctx, operation+" did not finish", "tenant_id", attempt.TenantID, "error", cause)
	return &IncompleteError{TenantID: attempt.TenantID, Cause: cause}
}
