package authentication

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/vsinghania/el-capitan/internal/platform/identity"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

type Dependencies struct {
	Repository     ICredentialRepository
	NewID          func() string
	GenerateSecret func() ([sha256.Size]byte, error)
	Now            func() time.Time
}

type Service struct{ dependencies Dependencies }

func NewService(dependencies Dependencies) (*Service, error) {
	if dependencies.Repository == nil || dependencies.NewID == nil || dependencies.GenerateSecret == nil || dependencies.Now == nil {
		return nil, errors.New("authentication requires storage, credential generation and a clock")
	}
	return &Service{dependencies: dependencies}, nil
}

func (service *Service) AuthenticateTenant(ctx context.Context, token string) (TenantIdentity, error) {
	key, err := service.authenticate(ctx, TenantKey, token)
	if err != nil {
		return TenantIdentity{}, err
	}
	principal := tenant.TenantContext{TenantID: key.TenantID, APIKeyID: tenant.APIKeyID(key.ID)}
	if !principal.Valid() || key.TenantStatus != tenant.StatusActive && key.TenantStatus != tenant.StatusSuspended {
		return TenantIdentity{}, ErrUnauthorized
	}
	return TenantIdentity{
		TenantContext: principal, Status: key.TenantStatus, CanReadBrokerCredentials: key.CanReadBrokerCredentials,
	}, nil
}

func (service *Service) AuthenticateOperator(ctx context.Context, token string) (OperatorIdentity, error) {
	key, err := service.authenticate(ctx, OperatorKey, token)
	if err != nil {
		return OperatorIdentity{}, err
	}
	return OperatorIdentity{APIKeyID: OperatorKeyID(key.ID)}, nil
}

func (service *Service) authenticate(ctx context.Context, class KeyClass, token string) (StoredKey, error) {
	id, digest, ok := parseCredential(class, token)
	if !ok {
		return StoredKey{}, ErrUnauthorized
	}
	key, err := service.dependencies.Repository.FindForAuthentication(ctx, class, id)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return StoredKey{}, err
	}
	matched := subtle.ConstantTimeCompare(digest[:], key.SecretHash[:]) == 1
	if err != nil || !matched || !key.Active {
		return StoredKey{}, ErrUnauthorized
	}
	return key, nil
}

func parseCredential(class KeyClass, token string) (string, [sha256.Size]byte, bool) {
	var digest [sha256.Size]byte
	raw, ok := strings.CutPrefix(token, string(class))
	id, encoded, separated := strings.Cut(raw, ".")
	if !ok || !separated || !identity.ValidDurableIdentifier(id) || len(encoded) != base64.RawURLEncoding.EncodedLen(sha256.Size) {
		return "", digest, false
	}
	secret, err := base64.RawURLEncoding.Strict().DecodeString(encoded)
	if err != nil || len(secret) != sha256.Size {
		return "", digest, false
	}
	return id, sha256.Sum256(secret), true
}

func (service *Service) CreateTenantKey(ctx context.Context, owner tenant.TenantID, request CreateKeyRequest) (IssuedKey, error) {
	if !owner.Valid() || owner == tenant.SystemID {
		return IssuedKey{}, ErrInvalid
	}
	return service.create(ctx, TenantKey, owner, request)
}

func (service *Service) CreateOperatorKey(ctx context.Context, request CreateKeyRequest) (IssuedKey, error) {
	if request.CanReadBrokerCredentials {
		return IssuedKey{}, ErrInvalid
	}
	return service.create(ctx, OperatorKey, "", request)
}

func (service *Service) create(ctx context.Context, class KeyClass, owner tenant.TenantID, request CreateKeyRequest) (IssuedKey, error) {
	if !ValidKeyName(request.Name) || request.ExpiresAt != nil && !request.ExpiresAt.After(service.dependencies.Now()) {
		return IssuedKey{}, ErrInvalid
	}
	id := service.dependencies.NewID()
	if !identity.ValidDurableIdentifier(id) {
		return IssuedKey{}, errors.New("credential ID generator returned an invalid ID")
	}
	secret, err := service.dependencies.GenerateSecret()
	if err != nil {
		return IssuedKey{}, err
	}
	metadata, err := service.dependencies.Repository.Create(ctx, class, StoredKey{
		KeyMetadata: KeyMetadata{
			ID: id, TenantID: owner, Name: request.Name, ExpiresAt: request.ExpiresAt,
			CanReadBrokerCredentials: request.CanReadBrokerCredentials,
		},
		SecretHash: sha256.Sum256(secret[:]),
	})
	if err != nil {
		return IssuedKey{}, err
	}
	return IssuedKey{Metadata: metadata, Token: string(class) + id + "." + base64.RawURLEncoding.EncodeToString(secret[:])}, nil
}

// ValidKeyName reports whether a new credential can use the name.
func ValidKeyName(name string) bool {
	if len(name) == 0 || len(name) > 128 || strings.TrimSpace(name) != name || !utf8.ValidString(name) {
		return false
	}
	for _, character := range name {
		if !unicode.IsPrint(character) {
			return false
		}
	}
	return true
}

func (service *Service) ListTenantKeys(ctx context.Context, owner tenant.TenantID, query KeyQuery) (KeyPage, error) {
	if !owner.Valid() {
		return KeyPage{}, ErrInvalid
	}
	return service.list(ctx, TenantKey, owner, query)
}

func (service *Service) ListOperatorKeys(ctx context.Context, query KeyQuery) (KeyPage, error) {
	return service.list(ctx, OperatorKey, "", query)
}

func (service *Service) list(ctx context.Context, class KeyClass, owner tenant.TenantID, query KeyQuery) (KeyPage, error) {
	if query.Limit < 0 || query.Limit > 100 || query.After != "" && !identity.ValidDurableIdentifier(query.After) {
		return KeyPage{}, ErrInvalid
	}
	if query.Limit == 0 {
		query.Limit = 25
	}
	limit := query.Limit
	query.Limit++
	items, err := service.dependencies.Repository.List(ctx, class, owner, query)
	if err != nil {
		return KeyPage{}, err
	}
	page := KeyPage{Items: items}
	if len(items) > limit {
		page.Items = items[:limit]
		page.NextAfter = items[limit-1].ID
	}
	return page, nil
}

func (service *Service) RevokeTenantKey(ctx context.Context, owner tenant.TenantID, id tenant.APIKeyID) error {
	if !owner.Valid() || !identity.ValidDurableIdentifier(string(id)) {
		return ErrInvalid
	}
	return service.dependencies.Repository.Revoke(ctx, TenantKey, owner, string(id))
}

// RevokeTenantKeyByID supports trusted database CLI access. The HTTP service
// contract requires an explicit tenant and cannot invoke this operation.
func (service *Service) RevokeTenantKeyByID(ctx context.Context, id tenant.APIKeyID) error {
	if !identity.ValidDurableIdentifier(string(id)) {
		return ErrInvalid
	}
	return service.dependencies.Repository.Revoke(ctx, TenantKey, "", string(id))
}

func (service *Service) RevokeOperatorKey(ctx context.Context, id OperatorKeyID) error {
	if !identity.ValidDurableIdentifier(string(id)) {
		return ErrInvalid
	}
	return service.dependencies.Repository.Revoke(ctx, OperatorKey, "", string(id))
}
