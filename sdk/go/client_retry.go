package elcapitan

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// RetryOptions configures application-level attempts. A non-nil policy with
// MaxRetries set to zero disables retries. Zero backoffs select defaults.
type RetryOptions struct {
	MaxRetries     int
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
}

type clientRetryPolicy struct {
	RetryOptions
	attemptTimeout   time.Duration
	operationTimeout time.Duration
}

type replayClass uint8

const (
	replayNever replayClass = iota
	replayRead
	// replayMutation requires an Idempotency-Key that the engine retains.
	replayMutation
	// replayDelete has no key. IDs are not reused, so a repeat cannot remove
	// another resource.
	replayDelete
)

// RequestError describes a failed public HTTP operation. Unwrap preserves
// errors.Is for cancellation and errors.As for structured API errors.
type RequestError struct {
	Attempts       int
	OutcomeUnknown bool
	err            error
}

func (failure *RequestError) Error() string { return failure.err.Error() }

func (failure *RequestError) Unwrap() error { return failure.err }

func newClientRetryPolicy(options ClientOptions) (clientRetryPolicy, error) {
	policy := clientRetryPolicy{
		RetryOptions:     RetryOptions{MaxRetries: 2},
		attemptTimeout:   options.AttemptTimeout,
		operationTimeout: options.OperationTimeout,
	}
	if options.Retry != nil {
		policy.RetryOptions = *options.Retry
	}
	if policy.InitialBackoff == 0 {
		policy.InitialBackoff = 200 * time.Millisecond
	}
	if policy.MaxBackoff == 0 {
		policy.MaxBackoff = 2 * time.Second
	}
	if policy.attemptTimeout == 0 {
		policy.attemptTimeout = defaultAttemptTimeout
	}
	if policy.operationTimeout == 0 {
		policy.operationTimeout = 15 * time.Second
	}
	const maxTimeout = 5 * time.Minute
	if policy.MaxRetries < 0 || policy.MaxRetries > 10 ||
		policy.InitialBackoff < time.Millisecond || policy.MaxBackoff < policy.InitialBackoff ||
		policy.MaxBackoff > maxTimeout || policy.attemptTimeout < time.Millisecond ||
		policy.attemptTimeout > maxTimeout || policy.operationTimeout < time.Millisecond ||
		policy.operationTimeout > maxTimeout {
		return clientRetryPolicy{}, errors.New("invalid public client retry or timeout configuration")
	}
	return policy, nil
}

func (policy clientRetryPolicy) delay(retry int, random func(int64) int64) time.Duration {
	ceiling := min(policy.InitialBackoff<<retry, policy.MaxBackoff)
	// Use whole milliseconds so the same jitter interval is used by Node.
	return time.Duration(random(int64(ceiling/time.Millisecond)+1)) * time.Millisecond
}

func validClientOperationKey(value string) bool {
	return len(value) <= 128 && printableAPIKey(value)
}

func transientClientError(err error) bool {
	var certificate *tls.CertificateVerificationError
	var invalidCertificate x509.UnknownAuthorityError
	var hostname x509.HostnameError
	var invalidRecord tls.RecordHeaderError
	var dns *net.DNSError
	if errors.Is(err, context.Canceled) || errors.As(err, &certificate) ||
		errors.As(err, &invalidCertificate) || errors.As(err, &hostname) || errors.As(err, &invalidRecord) ||
		errors.As(err, &dns) && dns.IsNotFound {
		return false
	}

	var network net.Error
	if errors.As(err, &network) && network.Timeout() {
		return true
	}
	return errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) ||
		errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.ECONNABORTED) || errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ENETUNREACH) || errors.Is(err, syscall.EHOSTUNREACH) ||
		dns != nil && dns.IsTemporary
}

func retryableClientStatus(status int) bool {
	switch status {
	case 408, 429, 500, 502, 503, 504:
		return true
	default:
		return false
	}
}

func retryAfterDelay(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	if strings.Trim(value, "0123456789") == "" {
		seconds, err := strconv.ParseUint(value, 10, 64)
		// No configured operation can wait this long. Saturate before multiplying.
		if err != nil || seconds > 300 {
			return 301 * time.Second
		}
		return time.Duration(seconds) * time.Second
	}
	date, err := http.ParseTime(value)
	if err != nil {
		return 0
	}
	return max(0, date.Sub(now))
}
