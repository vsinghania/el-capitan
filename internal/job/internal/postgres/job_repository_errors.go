package postgres

import (
	"context"
	"errors"
	"fmt"
	"net"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/vsinghania/workflow-engine/internal/job"
)

// Preserve error identity and SQLSTATE without exposing diagnostics to clients.
func persistenceError(operation string, err error) error {
	if errors.Is(err, job.ErrSubmissionConflict) {
		return err
	}
	var postgresError *pgconn.PgError
	if errors.As(err, &postgresError) {
		switch postgresError.Code {
		case "22003", "22P02", "22P05":
			return fmt.Errorf("%s: %w: %w", operation, job.ErrInvalidRequest, err)
		}
	}
	if transientPersistenceFailure(err) {
		return fmt.Errorf("%s: %w: %w", operation, job.ErrTemporarilyUnavailable, err)
	}
	return fmt.Errorf("%s: %w", operation, err)
}

func transientPersistenceFailure(err error) bool {
	var postgresError *pgconn.PgError
	if errors.As(err, &postgresError) {
		switch postgresError.Code {
		case "40001", "40P01", "57P01", "57P02", "57P03":
			return true
		}
		return len(postgresError.Code) >= 2 && postgresError.Code[:2] == "08"
	}
	var networkError net.Error
	return errors.Is(err, context.DeadlineExceeded) || errors.As(err, &networkError)
}
