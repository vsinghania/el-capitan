package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"time"

	"github.com/vsinghania/el-capitan/internal/execution"
	"github.com/vsinghania/el-capitan/internal/orchestration"
	"github.com/vsinghania/el-capitan/internal/schedule"
)

type Server struct {
	Address         string
	TLSCertFile     string
	TLSKeyFile      string
	BrokerURL       string
	RequestTimeout  time.Duration
	ShutdownTimeout time.Duration
	Provisioning    *Provisioning
	Lifecycle       execution.LifecycleOptions
	Orchestration   orchestration.Options
	Schedules       schedule.ServiceOptions
	Scheduler       schedule.SchedulerOptions
}

// LoadServer is separate so migrate/check do not require broker credentials.
func LoadServer() (Server, error) {
	configuration := Server{
		Address:         "127.0.0.1:8080",
		TLSCertFile:     os.Getenv("HTTP_TLS_CERT_FILE"),
		TLSKeyFile:      os.Getenv("HTTP_TLS_KEY_FILE"),
		RequestTimeout:  5 * time.Second,
		ShutdownTimeout: 30 * time.Second,
	}
	if address := os.Getenv("HTTP_ADDRESS"); address != "" {
		configuration.Address = address
	}
	if err := validateHTTPAddress(configuration.Address); err != nil {
		return Server{}, err
	}
	if err := configuration.validateTransport(); err != nil {
		return Server{}, err
	}
	if err := configuration.loadTimeoutOverrides(); err != nil {
		return Server{}, err
	}
	configuration.BrokerURL = os.Getenv("BROKER_URL")
	if err := validateBrokerURL(configuration.BrokerURL); err != nil {
		return Server{}, err
	}
	var err error
	configuration.Provisioning, err = LoadProvisioning()
	if err != nil {
		return Server{}, err
	}
	if configuration.Provisioning != nil && configuration.Provisioning.Timeout >= configuration.RequestTimeout {
		return Server{}, errors.New("BROKER_MANAGEMENT_TIMEOUT must be shorter than HTTP_REQUEST_TIMEOUT")
	}
	configuration.Lifecycle, err = loadLifecycleOptions()
	if err != nil {
		return Server{}, err
	}
	configuration.Orchestration, err = loadOrchestrationOptions()
	if err != nil {
		return Server{}, err
	}
	configuration.Schedules, err = loadScheduleServiceOptions()
	if err != nil {
		return Server{}, err
	}
	configuration.Scheduler, err = loadSchedulerOptions()
	return configuration, err
}

func (configuration Server) validateTransport() error {
	allowInsecure := false
	if value := os.Getenv("HTTP_ALLOW_INSECURE"); value != "" {
		enabled, err := strconv.ParseBool(value)
		if err != nil {
			return errors.New("HTTP_ALLOW_INSECURE must be a boolean")
		}
		allowInsecure = enabled
	}

	host, _, _ := net.SplitHostPort(configuration.Address)
	loopback := loopbackHost(host)
	if (configuration.TLSCertFile == "") != (configuration.TLSKeyFile == "") {
		return errors.New("HTTP_TLS_CERT_FILE and HTTP_TLS_KEY_FILE must be configured together")
	}
	if !loopback && configuration.TLSCertFile == "" && !allowInsecure {
		return errors.New("a non-loopback HTTP_ADDRESS requires TLS")
	}
	return nil
}

func validateHTTPAddress(address string) error {
	host, port, err := net.SplitHostPort(address)
	if err != nil || host == "" || len(host) > 253 {
		return errors.New("HTTP_ADDRESS must contain a host and port")
	}
	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 0 || portNumber > 65535 {
		return errors.New("HTTP_ADDRESS contains an invalid port")
	}

	return nil
}

func validateBrokerURL(value string) error {
	broker, err := url.Parse(value)
	if err != nil || broker.Hostname() == "" || (broker.Scheme != "amqp" && broker.Scheme != "amqps") {
		return errors.New("BROKER_URL must be an AMQP or AMQPS URL with a host")
	}

	return nil
}

func (configuration *Server) loadTimeoutOverrides() error {
	fields := []struct {
		name   string
		target *time.Duration
	}{
		{"HTTP_REQUEST_TIMEOUT", &configuration.RequestTimeout},
		{"HTTP_SHUTDOWN_TIMEOUT", &configuration.ShutdownTimeout},
	}
	for _, field := range fields {
		value := os.Getenv(field.name)
		if value == "" {
			continue
		}
		duration, err := time.ParseDuration(value)
		if err != nil || duration < time.Millisecond || duration > 5*time.Minute {
			return fmt.Errorf("%s must be between 1ms and 5m", field.name)
		}
		*field.target = duration
	}
	return nil
}
