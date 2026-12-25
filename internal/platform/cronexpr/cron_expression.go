// Package cronexpr evaluates standard five-field cron expressions in IANA timezones.
package cronexpr

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	_ "time/tzdata" // Minimal images have no system timezone database.

	"github.com/robfig/cron/v3"
)

var ErrInvalidExpression = errors.New("invalid cron expression or timezone")

// The upstream parser also understands descriptors, inline timezones and
// question marks. Restrict its input to the standard field alphabet.
var fieldPattern = regexp.MustCompile(`^[0-9A-Za-z*/,-]+$`)

const fieldCount = 5

// Expression is an immutable cron expression bound to a timezone.
type Expression struct {
	schedule cron.Schedule
	location *time.Location
}

// Parse accepts minute, hour, day-of-month, month and day-of-week fields.
// A day matches either day field when both are restricted.
func Parse(expression, timezone string) (Expression, error) {
	location, err := loadLocation(timezone)
	if err != nil {
		return Expression{}, err
	}
	fields := strings.Fields(expression)
	if len(fields) != fieldCount {
		return Expression{}, fmt.Errorf("%w: expected %d fields", ErrInvalidExpression, fieldCount)
	}
	for _, field := range fields {
		if !fieldPattern.MatchString(field) {
			return Expression{}, fmt.Errorf("%w: unsupported field syntax", ErrInvalidExpression)
		}
	}
	parser := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)
	schedule, err := parser.Parse(strings.Join(fields, " "))
	if err != nil {
		return Expression{}, fmt.Errorf("%w: %w", ErrInvalidExpression, err)
	}
	return Expression{schedule: schedule, location: location}, nil
}

func loadLocation(timezone string) (*time.Location, error) {
	// LoadLocation maps these two names to process-dependent zones.
	if timezone == "" || timezone == "Local" {
		return nil, fmt.Errorf("%w: an IANA timezone is required", ErrInvalidExpression)
	}
	location, err := time.LoadLocation(timezone)
	if err != nil {
		return nil, fmt.Errorf("%w: unknown timezone", ErrInvalidExpression)
	}
	return location, nil
}

// Next returns the first occurrence strictly after the instant in UTC. It
// returns the zero time when no occurrence exists within five years.
//
// A local time skipped by a daylight saving transition has no occurrence that
// day. A local time repeated by a transition occurs at both instants.
func (expression Expression) Next(after time.Time) time.Time {
	next := expression.schedule.Next(after.In(expression.location))
	if next.IsZero() {
		return time.Time{}
	}
	return next.UTC()
}
