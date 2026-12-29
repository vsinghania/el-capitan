// Package rabbitmq administers tenant users through the RabbitMQ Management
// HTTP API.
package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"time"

	"github.com/vsinghania/el-capitan/internal/provisioning"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

const (
	connectionPollInterval = 100 * time.Millisecond
	// connectionQuietPeriod is how long a deleted user must stay without
	// connections. It covers the delay before RabbitMQ lists a connection that
	// was opened just before the deletion, typically a few milliseconds.
	connectionQuietPeriod = time.Second
)

type Options struct {
	// ManagementURL has no credentials.
	ManagementURL      *url.URL
	ManagementUsername string
	ManagementPassword string
	// WorkerURL is the AMQP address given to workers, without credentials.
	WorkerURL   *url.URL
	VirtualHost string
	// MinimumAckTimeout must stay below the timeout of the deployment's policy for
	// ready queues.
	MinimumAckTimeout time.Duration
}

type administrator struct {
	management *managementClient
	options    Options
	// vhost is escaped for use in a management path.
	vhost string
}

func NewAdministrator(options Options) (provisioning.IBrokerAdministrator, error) {
	if options.ManagementURL == nil || options.ManagementUsername == "" || options.ManagementPassword == "" ||
		options.WorkerURL == nil || options.VirtualHost == "" || options.MinimumAckTimeout <= 0 {
		return nil, errors.New("broker administration requires a management identity, worker address and queue policy")
	}
	return &administrator{
		management: newManagementClient(options.ManagementURL, options.ManagementUsername, options.ManagementPassword),
		options:    options,
		vhost:      url.PathEscape(options.VirtualHost),
	}, nil
}

// The deployment installs this policy with scripts/worker-ack-timeout.sh. The
// pattern matches every name that workerwire.ReadyQueue returns.
const (
	workerQueuePolicyName    = "el-capitan-worker-ack-timeout"
	workerQueuePolicyPattern = "^workflow[.]v1[.]ready[.]"
	workerQueuePolicyTarget  = "quorum_queues"
)

type policy struct {
	Name       string `json:"name"`
	Pattern    string `json:"pattern"`
	ApplyTo    string `json:"apply-to"`
	Priority   int    `json:"priority"`
	Definition struct {
		ConsumerTimeout int64 `json:"consumer-timeout"`
	} `json:"definition"`
}

// CheckWorkerQueuePolicy requires the deployment's policy to outrank every other
// policy that could apply to a quorum queue. RabbitMQ uses only the matching
// policy with the highest priority, so the deployment's then applies to all ready
// queues, including those declared later. The patterns of other policies are not
// evaluated, so an unrelated policy with too high a priority is rejected too.
func (administrator *administrator) CheckWorkerQueuePolicy(ctx context.Context) error {
	var policies []policy
	_, err := administrator.management.call(ctx, "read queue policies", http.MethodGet,
		"/api/policies/"+administrator.vhost, nil, &policies, http.StatusOK)
	if err != nil {
		return err
	}
	index := slices.IndexFunc(policies, func(candidate policy) bool { return candidate.Name == workerQueuePolicyName })
	if index < 0 {
		return unsafePolicy(workerQueuePolicyName, "is missing")
	}
	installed := policies[index]
	if installed.Pattern != workerQueuePolicyPattern || installed.ApplyTo != workerQueuePolicyTarget {
		return unsafePolicy(installed.Name, "has another pattern or queue type")
	}
	if installed.Definition.ConsumerTimeout <= administrator.options.MinimumAckTimeout.Milliseconds() {
		return unsafePolicy(installed.Name, "has a timeout that is too short")
	}
	for _, other := range policies {
		if other.Name != installed.Name && other.mayApplyToQuorumQueues() && other.Priority >= installed.Priority {
			return unsafePolicy(other.Name, "could replace "+installed.Name)
		}
	}
	return nil
}

// mayApplyToQuorumQueues treats a target that it does not know as applicable.
func (policy policy) mayApplyToQuorumQueues() bool {
	switch policy.ApplyTo {
	case "exchanges", "classic_queues", "streams":
		return false
	default:
		return true
	}
}

func unsafePolicy(name, reason string) error {
	return fmt.Errorf("%w: policy %q %s", provisioning.ErrWorkerQueuePolicy, name, reason)
}

func (administrator *administrator) DeleteUser(ctx context.Context, username string) error {
	_, err := administrator.management.call(ctx, "delete user", http.MethodDelete, userPath(username), nil, nil,
		http.StatusNoContent, http.StatusNotFound)
	return err
}

type userSettings struct {
	Password string `json:"password"`
	Tags     string `json:"tags"`
}

type permissions struct {
	Configure string `json:"configure"`
	Write     string `json:"write"`
	Read      string `json:"read"`
}

// CreateUser requires RabbitMQ to report each write as a creation, because it
// answers 204 when it changed something that already existed. It verifies the
// result because a proxy or plugin can accept a write that RabbitMQ does not keep.
func (administrator *administrator) CreateUser(ctx context.Context, user provisioning.BrokerUser) error {
	path := userPath(user.Username)
	_, err := administrator.management.call(ctx, "create user", http.MethodPut, path,
		userSettings{Password: user.Password}, nil, http.StatusCreated)
	if err != nil {
		return err
	}
	wanted := tenantPermissions(user.TenantID)
	permissionPath := "/api/permissions/" + administrator.vhost + "/" + url.PathEscape(user.Username)
	_, err = administrator.management.call(ctx, "create permissions", http.MethodPut, permissionPath,
		wanted, nil, http.StatusCreated)
	if err != nil {
		return err
	}
	return administrator.verifyUser(ctx, path, permissionPath, wanted)
}

func (administrator *administrator) verifyUser(ctx context.Context, path, permissionPath string, wanted permissions) error {
	var stored struct {
		Tags []string `json:"tags"`
	}
	if _, err := administrator.management.call(ctx, "verify user", http.MethodGet, path, nil, &stored, http.StatusOK); err != nil {
		return err
	}
	var granted permissions
	if _, err := administrator.management.call(ctx, "verify permissions", http.MethodGet, permissionPath, nil, &granted, http.StatusOK); err != nil {
		return err
	}
	if len(stored.Tags) != 0 || granted != wanted {
		return unavailable("verify user", "stored user differs from the request")
	}
	return nil
}

// tenantPermissions must match scripts/tenant-broker-permissions.sh. A valid
// tenant ID has no characters with a special meaning in a pattern.
func tenantPermissions(owner tenant.TenantID) permissions {
	id := string(owner)
	ready := `workflow\.v1\.ready\.` + id + `\.[A-Za-z0-9_-]{1,100}`
	deadLetter := `workflow\.v1\.dlx\.` + id
	quarantine := `workflow\.v1\.quarantine\.` + id
	return permissions{
		Configure: "^(" + ready + "|" + deadLetter + "|" + quarantine + ")$",
		Write:     "^(" + deadLetter + "|" + quarantine + ")$",
		Read:      "^(" + ready + "|" + deadLetter + ")$",
	}
}

// RevokeUser relies on the deletion to stop new connections, including logins
// that were still in progress. A connection that was already open can keep
// consuming until it is closed.
func (administrator *administrator) RevokeUser(ctx context.Context, username string) error {
	if err := administrator.DeleteUser(ctx, username); err != nil {
		return err
	}
	_, err := administrator.management.call(ctx, "verify user deletion", http.MethodGet, userPath(username), nil, nil,
		http.StatusNotFound)
	if err != nil {
		return err
	}
	return administrator.closeConnections(ctx, username)
}

// closeConnections returns once no connection was listed for the whole quiet
// period. Each connection that appears restarts it.
func (administrator *administrator) closeConnections(ctx context.Context, username string) error {
	path := "/api/connections/username/" + url.PathEscape(username)
	var quietSince time.Time
	for {
		var open []struct{}
		if _, err := administrator.management.call(ctx, "read connections", http.MethodGet, path, nil, &open, http.StatusOK); err != nil {
			return err
		}
		switch {
		case len(open) != 0:
			quietSince = time.Time{}
			_, err := administrator.management.call(ctx, "close connections", http.MethodDelete, path, nil, nil, http.StatusNoContent)
			if err != nil {
				return err
			}
		case quietSince.IsZero():
			quietSince = time.Now()
		case time.Since(quietSince) >= connectionQuietPeriod:
			return nil
		}
		select {
		case <-ctx.Done():
			return unavailable("close connections", transportFailure(ctx.Err()))
		case <-time.After(connectionPollInterval):
		}
	}
}

func (administrator *administrator) WorkerURL(username, password string) string {
	worker := *administrator.options.WorkerURL
	worker.User = url.UserPassword(username, password)
	return worker.String()
}

func userPath(username string) string {
	return "/api/users/" + url.PathEscape(username)
}
