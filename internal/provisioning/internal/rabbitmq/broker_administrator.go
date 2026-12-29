// Package rabbitmq administers tenant users through the RabbitMQ Management
// HTTP API.
package rabbitmq

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"regexp"
	"time"

	"github.com/vsinghania/el-capitan/internal/provisioning"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workerwire"
)

const connectionPollInterval = 100 * time.Millisecond

type Options struct {
	// ManagementURL has no credentials.
	ManagementURL      *url.URL
	ManagementUsername string
	ManagementPassword string
	// WorkerURL is the AMQP address given to workers, without credentials.
	WorkerURL   *url.URL
	VirtualHost string
	// MinimumAckTimeout must stay below the acknowledgement timeout that the
	// broker applies to ready queues.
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

type policy struct {
	Pattern    string `json:"pattern"`
	ApplyTo    string `json:"apply-to"`
	Priority   int    `json:"priority"`
	Definition struct {
		ConsumerTimeout int64 `json:"consumer-timeout"`
	} `json:"definition"`
}

func (policy policy) appliesTo(queue string) bool {
	switch policy.ApplyTo {
	case "all", "queues", "quorum_queues":
	default:
		return false
	}
	pattern, err := regexp.Compile(policy.Pattern)
	return err == nil && pattern.MatchString(queue)
}

// CheckWorkerQueuePolicy selects a policy as RabbitMQ does, by the highest
// priority. Equal priorities have no defined order, so all of them must pass.
func (administrator *administrator) CheckWorkerQueuePolicy(ctx context.Context, owner tenant.TenantID) error {
	var policies []policy
	_, err := administrator.management.call(ctx, "read queue policies", http.MethodGet,
		"/api/policies/"+administrator.vhost, nil, &policies, http.StatusOK)
	if err != nil {
		return err
	}
	queue := workerwire.ReadyQueue(string(owner), "policy-check")
	var effective []policy
	for _, candidate := range policies {
		if !candidate.appliesTo(queue) {
			continue
		}
		if len(effective) != 0 && candidate.Priority > effective[0].Priority {
			effective = nil
		}
		if len(effective) == 0 || candidate.Priority == effective[0].Priority {
			effective = append(effective, candidate)
		}
	}
	if len(effective) == 0 {
		return provisioning.ErrWorkerQueuePolicy
	}
	for _, candidate := range effective {
		if candidate.Definition.ConsumerTimeout <= administrator.options.MinimumAckTimeout.Milliseconds() {
			return provisioning.ErrWorkerQueuePolicy
		}
	}
	return nil
}

func (administrator *administrator) UserExists(ctx context.Context, username string) (bool, error) {
	status, err := administrator.management.call(ctx, "read user", http.MethodGet, userPath(username), nil, nil,
		http.StatusOK, http.StatusNotFound)
	return status == http.StatusOK, err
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

// ApplyUser is idempotent. It verifies the result because a proxy or plugin can
// accept a write that RabbitMQ does not keep.
func (administrator *administrator) ApplyUser(ctx context.Context, user provisioning.BrokerUser) error {
	path := userPath(user.Username)
	_, err := administrator.management.call(ctx, "write user", http.MethodPut, path,
		userSettings{Password: user.Password}, nil, http.StatusCreated, http.StatusNoContent)
	if err != nil {
		return err
	}
	wanted := tenantPermissions(user.TenantID)
	permissionPath := "/api/permissions/" + administrator.vhost + "/" + url.PathEscape(user.Username)
	_, err = administrator.management.call(ctx, "write permissions", http.MethodPut, permissionPath,
		wanted, nil, http.StatusCreated, http.StatusNoContent)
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

// CloseConnections repeats until two reads in a row find no connection. The
// second read catches a client that logged in just before the password changed
// and was not listed yet.
func (administrator *administrator) CloseConnections(ctx context.Context, username string) error {
	path := "/api/connections/username/" + url.PathEscape(username)
	for emptyReads := 0; emptyReads < 2; {
		var open []struct{}
		if _, err := administrator.management.call(ctx, "read connections", http.MethodGet, path, nil, &open, http.StatusOK); err != nil {
			return err
		}
		emptyReads++
		if len(open) != 0 {
			emptyReads = 0
			_, err := administrator.management.call(ctx, "close connections", http.MethodDelete, path, nil, nil, http.StatusNoContent)
			if err != nil {
				return err
			}
		}
		select {
		case <-ctx.Done():
			return unavailable("close connections", transportFailure(ctx.Err()))
		case <-time.After(connectionPollInterval):
		}
	}
	return nil
}

func (administrator *administrator) WorkerURL(username, password string) string {
	worker := *administrator.options.WorkerURL
	worker.User = url.UserPassword(username, password)
	return worker.String()
}

func userPath(username string) string {
	return "/api/users/" + url.PathEscape(username)
}
