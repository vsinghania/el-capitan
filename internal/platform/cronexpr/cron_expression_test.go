package cronexpr

import (
	"errors"
	"testing"
	"time"
)

func TestNextUsesTimezoneAndCalendar(t *testing.T) {
	for _, test := range []struct {
		name, expression, timezone, after string
		want                              []string
	}{
		{"utc", "*/15 * * * *", "UTC", "2026-12-26T10:07:30Z", []string{"2026-12-26T10:15:00Z", "2026-12-26T10:30:00Z"}},
		{"strictly after", "0 9 * * *", "UTC", "2026-12-26T09:00:00Z", []string{"2026-12-27T09:00:00Z"}},
		{"offset timezone", "0 9 * * *", "Asia/Kolkata", "2026-12-26T00:00:00Z", []string{"2026-12-26T03:30:00Z"}},
		{"names and extra spaces", " 0  12 * JAN  MON-FRI ", "UTC", "2026-12-26T00:00:00Z", []string{"2027-01-01T12:00:00Z", "2027-01-04T12:00:00Z"}},
		{"either day field", "0 0 13 * 5", "UTC", "2026-12-26T00:00:00Z", []string{"2027-01-01T00:00:00Z", "2027-01-08T00:00:00Z", "2027-01-13T00:00:00Z"}},
		{"leap day", "0 0 29 2 *", "UTC", "2026-12-26T00:00:00Z", []string{"2028-02-29T00:00:00Z"}},
		{"unsatisfiable", "0 0 30 2 *", "UTC", "2026-12-26T00:00:00Z", []string{"0001-01-01T00:00:00Z"}},
		// New York skips 02:00-03:00 on 14 March and repeats 01:00-02:00 on 7 November.
		{"wall clock across offset change", "0 9 * * *", "America/New_York", "2027-03-13T13:00:00Z", []string{"2027-03-13T14:00:00Z", "2027-03-14T13:00:00Z"}},
		{"nonexistent local time", "30 2 * * *", "America/New_York", "2027-03-13T08:00:00Z", []string{"2027-03-15T06:30:00Z"}},
		{"ambiguous local time", "30 1 * * *", "America/New_York", "2027-11-07T00:00:00Z", []string{"2027-11-07T05:30:00Z", "2027-11-07T06:30:00Z", "2027-11-08T06:30:00Z"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			expression, err := Parse(test.expression, test.timezone)
			if err != nil {
				t.Fatal(err)
			}
			at, err := time.Parse(time.RFC3339, test.after)
			if err != nil {
				t.Fatal(err)
			}
			for _, want := range test.want {
				at = expression.Next(at)
				if at.Format(time.RFC3339) != want || at.Location() != time.UTC {
					t.Fatalf("next occurrence %s, want %s", at, want)
				}
			}
		})
	}
}

func TestParseRejectsUnsupportedSyntax(t *testing.T) {
	for _, test := range []struct{ expression, timezone string }{
		{"", "UTC"}, {"* * * *", "UTC"}, {"0 * * * * *", "UTC"}, {"@daily", "UTC"}, {"@every 5m", "UTC"},
		{"TZ=UTC", "UTC"}, {"TZ=UTC 0 9 * *", "UTC"}, {"CRON_TZ=UTC 0 9 * * *", "UTC"}, {"0 9 ? * *", "UTC"},
		{"60 * * * *", "UTC"}, {"* 24 * * *", "UTC"}, {"*/0 * * * *", "UTC"}, {"5-1 * * * *", "UTC"}, {"0 9 L * *", "UTC"},
		{"0 9 * * *", ""}, {"0 9 * * *", "Local"}, {"0 9 * * *", "Mars/Olympus"}, {"0 9 * * *", "../UTC"}, {"0 9 * * *", "+05:30"},
	} {
		if _, err := Parse(test.expression, test.timezone); !errors.Is(err, ErrInvalidExpression) {
			t.Errorf("Parse(%q, %q) = %v", test.expression, test.timezone, err)
		}
	}
}
