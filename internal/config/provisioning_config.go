package config

import (
	"encoding/hex"
	"errors"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// minimumManagementTimeout leaves room for a rotation, which watches for
// connections of the old user for at least a second.
const minimumManagementTimeout = 2 * time.Second

// Provisioning configures the RabbitMQ management access that creates tenant
// users. The URLs carry no credentials.
type Provisioning struct {
	ManagementURL      *url.URL
	ManagementUsername string
	ManagementPassword string
	WorkerBrokerURL    *url.URL
	VirtualHost        string
	Timeout            time.Duration
	// CredentialsKey encrypts the broker passwords that PostgreSQL stores.
	CredentialsKey [32]byte
}

// LoadProvisioning returns nil when automatic provisioning is not configured.
// The server and the tenant commands share it.
func LoadProvisioning() (*Provisioning, error) {
	management, workerURL := os.Getenv("BROKER_MANAGEMENT_URL"), os.Getenv("WORKER_BROKER_URL")
	if management == "" {
		if workerURL != "" {
			return nil, errors.New("WORKER_BROKER_URL requires BROKER_MANAGEMENT_URL")
		}
		return nil, nil
	}
	broker := os.Getenv("BROKER_URL")
	if err := validateBrokerURL(broker); err != nil {
		return nil, err
	}
	publisher, err := url.Parse(broker)
	if err != nil {
		return nil, errors.New("BROKER_URL is invalid")
	}
	configuration := &Provisioning{Timeout: 3 * time.Second}
	if err := configuration.loadManagementIdentity(management, publisher.User.Username()); err != nil {
		return nil, err
	}
	if err := configuration.loadWorkerAddress(workerURL, publisher); err != nil {
		return nil, err
	}
	if err := configuration.loadCredentialsKey(); err != nil {
		return nil, err
	}
	if value := os.Getenv("BROKER_MANAGEMENT_TIMEOUT"); value != "" {
		configuration.Timeout, err = time.ParseDuration(value)
		if err != nil || configuration.Timeout < minimumManagementTimeout || configuration.Timeout > time.Minute {
			return nil, errors.New("BROKER_MANAGEMENT_TIMEOUT must be between 2s and 1m")
		}
	}
	return configuration, nil
}

func (configuration *Provisioning) loadManagementIdentity(value, publisher string) error {
	management, err := url.Parse(value)
	if err != nil || management.Hostname() == "" || management.Scheme != "http" && management.Scheme != "https" ||
		management.RawQuery != "" || management.Fragment != "" {
		return errors.New("BROKER_MANAGEMENT_URL must be an HTTP or HTTPS URL with a host")
	}
	allowInsecure := false
	if value := os.Getenv("BROKER_MANAGEMENT_ALLOW_INSECURE"); value != "" {
		if allowInsecure, err = strconv.ParseBool(value); err != nil {
			return errors.New("BROKER_MANAGEMENT_ALLOW_INSECURE must be a boolean")
		}
	}
	if management.Scheme == "http" && !loopbackHost(management.Hostname()) && !allowInsecure {
		return errors.New("a non-loopback BROKER_MANAGEMENT_URL requires HTTPS")
	}
	configuration.ManagementUsername = management.User.Username()
	configuration.ManagementPassword, _ = management.User.Password()
	if configuration.ManagementUsername == "" || configuration.ManagementPassword == "" {
		return errors.New("BROKER_MANAGEMENT_URL must contain the management username and password")
	}
	if configuration.ManagementUsername == publisher {
		return errors.New("BROKER_MANAGEMENT_URL must use another RabbitMQ user than BROKER_URL")
	}
	management.User = nil
	configuration.ManagementURL = management
	return nil
}

// loadWorkerAddress defaults to the publisher's address. Workers and the
// publisher must share a virtual host to use the same queues.
func (configuration *Provisioning) loadWorkerAddress(value string, publisher *url.URL) error {
	worker := *publisher
	worker.User = nil
	if value != "" {
		parsed, err := url.Parse(value)
		if err != nil || validateBrokerURL(value) != nil || parsed.User != nil {
			return errors.New("WORKER_BROKER_URL must be an AMQP or AMQPS URL with a host and no credentials")
		}
		worker = *parsed
	}
	publisherHost, publisherErr := virtualHost(publisher)
	workerHost, workerErr := virtualHost(&worker)
	if publisherErr != nil || workerErr != nil || publisherHost != workerHost {
		return errors.New("WORKER_BROKER_URL must use the virtual host of BROKER_URL")
	}
	configuration.WorkerBrokerURL, configuration.VirtualHost = &worker, workerHost
	return nil
}

// loadCredentialsKey requires the key, because every new broker password is stored.
func (configuration *Provisioning) loadCredentialsKey() error {
	key, err := hex.DecodeString(os.Getenv("BROKER_CREDENTIALS_ENCRYPTION_KEY"))
	if err != nil || len(key) != len(configuration.CredentialsKey) {
		return errors.New("BROKER_MANAGEMENT_URL requires BROKER_CREDENTIALS_ENCRYPTION_KEY with 64 hexadecimal characters")
	}
	configuration.CredentialsKey = [32]byte(key)
	return nil
}

// virtualHost decodes the path of an AMQP URL. An empty path selects the
// default virtual host.
func virtualHost(address *url.URL) (string, error) {
	name := strings.TrimPrefix(address.EscapedPath(), "/")
	if name == "" {
		return "/", nil
	}
	return url.PathUnescape(name)
}

func loopbackHost(host string) bool {
	return host == "localhost" || net.ParseIP(host).IsLoopback()
}
