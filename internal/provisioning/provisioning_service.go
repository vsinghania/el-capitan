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

// Dependencies may omit Broker and Passwords. The service then replays completed
// creations and rejects everything else.
type Dependencies struct {
	Repository       IProvisioningRepository
	Broker           IBrokerAdministrator
	Passwords        IPasswordCipher
	NewID            func() string
	GeneratePassword func() string
}

// Options bounds the work of one attempt after its reservation.
type Options struct {
	BrokerTimeout time.Duration
}

// issuedPassword is the password of an attempt's user in both forms.
type issuedPassword struct {
	plaintext string
	encrypted []byte
}

type provisioningService struct {
	dependencies Dependencies
	options      Options
}

func NewService(dependencies Dependencies, options Options) (IService, error) {
	if dependencies.Repository == nil || dependencies.NewID == nil || dependencies.GeneratePassword == nil {
		return nil, errors.New("provisioning requires storage and credential generation")
	}
	if dependencies.Broker != nil && options.BrokerTimeout <= 0 {
		return nil, errors.New("provisioning requires a positive broker timeout")
	}
	if dependencies.Broker != nil && dependencies.Passwords == nil {
		return nil, errors.New("provisioning requires broker password encryption")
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
	attempt, existing, completed, err := service.dependencies.Repository.BeginCreation(ctx, CreationReservation{
		Reservation:    service.newReservation(id),
		IdempotencyKey: request.IdempotencyKey,
		Fingerprint:    request.fingerprint(),
		Name:           request.Name,
	})
	if err != nil || completed {
		return existing, err
	}
	created, err := service.finishCreation(ctx, attempt, authentication.CreateKeyRequest{
		Name: request.InitialKeyName, CanReadBrokerCredentials: request.InitialKeyCanReadBrokerCredentials,
	})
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

func (service *provisioningService) finishCreation(ctx context.Context, attempt Attempt, initialKey authentication.CreateKeyRequest) (CreatedTenant, error) {
	ctx, cancel := service.brokerContext(ctx)
	defer cancel()
	if err := service.dependencies.Broker.CheckWorkerQueuePolicy(ctx); err != nil {
		return CreatedTenant{}, err
	}
	password, err := service.createBrokerUser(ctx, attempt)
	if err != nil {
		return CreatedTenant{}, err
	}
	activated, issued, err := service.dependencies.Repository.CompleteCreation(ctx, attempt, password.encrypted, initialKey)
	if err != nil {
		return CreatedTenant{}, err
	}
	return CreatedTenant{
		Tenant:       activated,
		Created:      true,
		InitialKeyID: issued.Metadata.ID,
		APIKey:       issued.Token,
		BrokerURL:    service.dependencies.Broker.WorkerURL(attempt.Username(), password.plaintext),
	}, nil
}

func (service *provisioningService) RotateBrokerCredentials(ctx context.Context, id tenant.TenantID) (string, error) {
	if !(tenant.TenantContext{TenantID: id}).ValidExecutionTenant() {
		return "", ErrInvalid
	}
	if service.dependencies.Broker == nil {
		return "", ErrBrokerNotConfigured
	}
	attempt, err := service.dependencies.Repository.BeginRotation(ctx, service.newReservation(id))
	if err != nil {
		return "", err
	}
	password, err := service.finishRotation(ctx, attempt)
	if err != nil {
		return "", service.abandon(ctx, attempt, "broker credential rotation", err)
	}
	return service.dependencies.Broker.WorkerURL(attempt.Username(), password), nil
}

func (service *provisioningService) ReadBrokerCredentials(ctx context.Context, principal authentication.TenantIdentity) (string, error) {
	if !principal.ValidExecutionTenant() || !principal.CanReadBrokerCredentials {
		return "", ErrCredentialsForbidden
	}
	if service.dependencies.Broker == nil {
		return "", ErrBrokerNotConfigured
	}
	stored, err := service.dependencies.Repository.ReadCredentials(ctx, principal.TenantID)
	if err != nil {
		return "", err
	}
	if err := stored.requireUsable(); err != nil {
		return "", err
	}
	password, err := service.dependencies.Passwords.Decrypt(principal.TenantID, stored.Username, stored.EncryptedPassword)
	if err != nil {
		return "", err
	}
	return service.dependencies.Broker.WorkerURL(stored.Username, password), nil
}

// finishRotation prepares the new user first, so a failure until then leaves the
// current credentials working.
func (service *provisioningService) finishRotation(ctx context.Context, attempt Attempt) (string, error) {
	ctx, cancel := service.brokerContext(ctx)
	defer cancel()
	password, err := service.createBrokerUser(ctx, attempt)
	if err != nil {
		return "", err
	}
	if attempt.CurrentUsername != "" {
		if err := service.dependencies.Broker.RevokeUser(ctx, attempt.CurrentUsername); err != nil {
			return "", err
		}
	}
	return password.plaintext, service.dependencies.Repository.CompleteRotation(ctx, attempt, password.encrypted)
}

// brokerContext ends well before the attempt's lease, so two attempts never
// write to the broker together.
func (service *provisioningService) brokerContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, service.options.BrokerTimeout)
}

func (service *provisioningService) newReservation(id tenant.TenantID) Reservation {
	return Reservation{
		Attempt: Attempt{ID: service.dependencies.NewID(), TenantID: id},
		Lease:   service.options.BrokerTimeout + leaseMargin,
	}
}

// createBrokerUser returns the password of the attempt's own user. It holds no
// transaction while it calls the broker. The user of an unfinished attempt goes
// first, so at most one is ever left behind.
func (service *provisioningService) createBrokerUser(ctx context.Context, attempt Attempt) (issuedPassword, error) {
	user := BrokerUser{
		TenantID: attempt.TenantID, Username: attempt.Username(), Password: service.dependencies.GeneratePassword(),
	}
	encrypted, err := service.dependencies.Passwords.Encrypt(user)
	if err != nil {
		return issuedPassword{}, err
	}
	if attempt.PendingUsername != "" {
		if err := service.dependencies.Broker.DeleteUser(ctx, attempt.PendingUsername); err != nil {
			return issuedPassword{}, err
		}
		if err := service.dependencies.Repository.ForgetCandidate(ctx, attempt); err != nil {
			return issuedPassword{}, err
		}
	}
	if err := service.dependencies.Repository.RecordCandidate(ctx, attempt); err != nil {
		return issuedPassword{}, err
	}
	return issuedPassword{plaintext: user.Password, encrypted: encrypted}, service.dependencies.Broker.CreateUser(ctx, user)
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
