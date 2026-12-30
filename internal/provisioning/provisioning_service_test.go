package provisioning

import (
	"context"
	"errors"
	"testing"

	"github.com/vsinghania/el-capitan/internal/authentication"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

type storedAccount struct {
	IProvisioningRepository
	credentials StoredCredentials
	err         error
	reads       int
}

func (account *storedAccount) ReadCredentials(context.Context, tenant.TenantID) (StoredCredentials, error) {
	account.reads++
	return account.credentials, account.err
}

type addressOnlyBroker struct{ IBrokerAdministrator }

func (addressOnlyBroker) WorkerURL(username, password string) string {
	return "amqp://" + username + ":" + password + "@broker/"
}

type prefixCipher struct{ IPasswordCipher }

func (prefixCipher) Decrypt(owner tenant.TenantID, username string, ciphertext []byte) (string, error) {
	return string(owner) + "/" + username + "/" + string(ciphertext), nil
}

func newReadService(t *testing.T, account *storedAccount, broker IBrokerAdministrator) IService {
	t.Helper()
	service, err := NewService(Dependencies{
		Repository: account, Broker: broker, Passwords: prefixCipher{},
		NewID: func() string { return "id" }, GeneratePassword: func() string { return "password" },
	}, Options{BrokerTimeout: 1})
	if err != nil {
		t.Fatal(err)
	}
	return service
}

func TestReadBrokerCredentials(t *testing.T) {
	usable := StoredCredentials{TenantStatus: tenant.StatusActive, Username: "user", EncryptedPassword: []byte("stored")}
	change := func(apply func(*StoredCredentials)) StoredCredentials {
		changed := usable
		apply(&changed)
		return changed
	}
	for name, test := range map[string]struct {
		stored StoredCredentials
		err    error
		want   error
	}{
		"usable":       {stored: usable},
		"suspended":    {stored: change(func(stored *StoredCredentials) { stored.TenantStatus = tenant.StatusSuspended }), want: tenant.ErrSuspended},
		"provisioning": {stored: change(func(stored *StoredCredentials) { stored.TenantStatus = tenant.StatusProvisioning }), want: tenant.ErrProvisioning},
		"pending":      {stored: change(func(stored *StoredCredentials) { stored.ChangePending = true }), want: ErrCredentialsPending},
		"first change pending": {stored: StoredCredentials{TenantStatus: tenant.StatusActive, ChangePending: true},
			want: ErrCredentialsPending},
		"no managed user": {stored: StoredCredentials{TenantStatus: tenant.StatusActive}, want: ErrCredentialsNotStored},
		"no password":     {stored: change(func(stored *StoredCredentials) { stored.EncryptedPassword = nil }), want: ErrCredentialsNotStored},
		"storage outage":  {err: ErrUnavailable, want: ErrUnavailable},
	} {
		t.Run(name, func(t *testing.T) {
			service := newReadService(t, &storedAccount{credentials: test.stored, err: test.err}, addressOnlyBroker{})
			workerURL, err := service.ReadBrokerCredentials(t.Context(), authentication.TenantIdentity{
				TenantContext: tenant.TenantContext{TenantID: "acme"}, CanReadBrokerCredentials: true,
			})
			if !errors.Is(err, test.want) {
				t.Fatalf("error = %v, want %v", err, test.want)
			}
			if want := "amqp://user:acme/user/stored@broker/"; test.want == nil && workerURL != want || test.want != nil && workerURL != "" {
				t.Fatalf("worker URL = %q", workerURL)
			}
		})
	}
}

func TestReadBrokerCredentialsChecksTheRightFirst(t *testing.T) {
	account := &storedAccount{}
	allowed := authentication.TenantIdentity{TenantContext: tenant.TenantContext{TenantID: "acme"}, CanReadBrokerCredentials: true}
	denied := allowed
	denied.CanReadBrokerCredentials = false
	if _, err := newReadService(t, account, addressOnlyBroker{}).ReadBrokerCredentials(t.Context(), denied); !errors.Is(err, ErrCredentialsForbidden) {
		t.Errorf("a key without the right got %v", err)
	}
	if _, err := newReadService(t, account, nil).ReadBrokerCredentials(t.Context(), denied); !errors.Is(err, ErrCredentialsForbidden) {
		t.Errorf("a key without the right learned about the configuration: %v", err)
	}
	if _, err := newReadService(t, account, nil).ReadBrokerCredentials(t.Context(), allowed); !errors.Is(err, ErrBrokerNotConfigured) {
		t.Errorf("a service without a broker returned %v", err)
	}
	if account.reads != 0 {
		t.Error("a refused request read the stored credentials")
	}
}

// Stored fingerprints of earlier requests must keep matching.
func TestCreateRequestFingerprintChangesOnlyWithTheRight(t *testing.T) {
	const beforeTheRightExisted = "c566c80530f493d2b1ed88c56df49d05a8e08e90db594817e28982d64f126e3f"
	request := CreateRequest{Name: "acme", InitialKeyName: "initial"}
	if fingerprint := request.fingerprint(); fingerprint != beforeTheRightExisted {
		t.Errorf("fingerprint of an earlier request changed to %s", fingerprint)
	}
	request.InitialKeyCanReadBrokerCredentials = true
	if request.fingerprint() == beforeTheRightExisted {
		t.Error("the right is not part of the request")
	}
}

func TestServiceWithABrokerRequiresEncryption(t *testing.T) {
	_, err := NewService(Dependencies{
		Repository: &storedAccount{}, Broker: addressOnlyBroker{},
		NewID: func() string { return "id" }, GeneratePassword: func() string { return "password" },
	}, Options{BrokerTimeout: 1})
	if err == nil {
		t.Fatal("the service would lose the passwords it issues")
	}
}
