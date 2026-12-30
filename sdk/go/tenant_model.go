package elcapitan

type TenantStatus string

const (
	TenantActive TenantStatus = "active"
	// TenantSuspended rejects every client operation except GetCurrentTenant
	// with tenant_suspended. Workers keep settling accepted tasks.
	TenantSuspended TenantStatus = "suspended"
)

type CurrentTenant struct {
	ID     string       `json:"id"`
	Status TenantStatus `json:"status"`
}

type TenantBrokerCredentials struct {
	TenantID          string            `json:"tenant_id"`
	BrokerCredentials BrokerCredentials `json:"broker_credentials"`
}

type BrokerCredentials struct {
	// URL contains the username and password. Pass it to a worker as
	// WorkerOptions.BrokerURL.
	URL string `json:"url"`
}
