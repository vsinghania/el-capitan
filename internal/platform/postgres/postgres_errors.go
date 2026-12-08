package postgres

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

// IsUnavailable identifies transient storage and connection failures without
// exposing server diagnostics to API adapters.
func IsUnavailable(err error) bool {
	var serverError *pgconn.PgError
	if errors.As(err, &serverError) {
		switch serverError.Code {
		case "40001", "40P01", "53300", "57P01", "57P02", "57P03":
			return true
		}
		return strings.HasPrefix(serverError.Code, "08")
	}
	var networkError net.Error
	var connectError *pgconn.ConnectError
	return errors.As(err, &networkError) || errors.As(err, &connectError) ||
		errors.Is(err, driver.ErrBadConn) || errors.Is(err, sql.ErrConnDone) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)
}
