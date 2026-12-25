package schedule

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestScheduleValidation(t *testing.T) {
	valid := intervalSchedule(time.Second, 0)
	if err := valid.validate(); err != nil {
		t.Fatal(err)
	}
	if err := cronSchedule("0 9 * * *").validate(); err != nil {
		t.Fatal(err)
	}
	tests := map[string]func(*Schedule){
		"empty name":            func(item *Schedule) { item.Name = "" },
		"padded name":           func(item *Schedule) { item.Name = " daily" },
		"long name":             func(item *Schedule) { item.Name = strings.Repeat("a", 129) },
		"negative version":      func(item *Schedule) { item.Definition.Version = -1 },
		"unknown type":          func(item *Schedule) { item.Type = "rate" },
		"short interval":        func(item *Schedule) { item.Interval.Every = time.Second - time.Millisecond },
		"fractional interval":   func(item *Schedule) { item.Interval.Every = time.Second + time.Microsecond },
		"negative delay":        func(item *Schedule) { item.Interval.InitialDelay = -time.Second },
		"empty window":          func(item *Schedule) { item.StartsAt, item.EndsAt = &base, &base },
		"reversed window":       func(item *Schedule) { item.StartsAt, item.EndsAt = &base, new(base.Add(-time.Second)) },
		"cron without timezone": func(item *Schedule) { *item = cronSchedule("0 9 * * *"); item.Cron.Timezone = "" },
		"unknown overlap":       func(item *Schedule) { *item = cronSchedule("0 9 * * *"); item.Cron.Overlap = "buffer" },
		"unknown misfire":       func(item *Schedule) { *item = cronSchedule("0 9 * * *"); item.Cron.Misfire = "fire_all" },
	}
	for name, change := range tests {
		t.Run(name, func(t *testing.T) {
			item := valid
			change(&item)
			if err := item.validate(); !errors.Is(err, ErrInvalidRequest) {
				t.Fatalf("validation: %v", err)
			}
		})
	}
}

func TestTimingRejectsFieldsOfTheOtherType(t *testing.T) {
	interval, cron := intervalSchedule(time.Second, 0), cronSchedule("0 9 * * *")
	for name, err := range map[string]error{
		"overlap on interval":   Timing{Overlap: new(OverlapSkip)}.applyTo(&interval),
		"misfire on interval":   Timing{Misfire: new(MisfireSkip)}.applyTo(&interval),
		"timezone on interval":  Timing{Timezone: new("UTC")}.applyTo(&interval),
		"interval on cron":      Timing{Interval: new(time.Minute)}.applyTo(&cron),
		"initial delay on cron": Timing{InitialDelay: new(time.Duration(0))}.applyTo(&cron),
	} {
		if !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestPlannedRunRespectsExclusiveEnd(t *testing.T) {
	item := intervalSchedule(time.Second, 0)
	item.NextRunAt = &base
	item.EndsAt = &base
	if item.PlannedRunAt() != nil {
		t.Fatal("a run at the exclusive end was reported as planned")
	}
	item.EndsAt = new(base.Add(time.Microsecond))
	if item.PlannedRunAt() == nil {
		t.Fatal("a run inside the window was hidden")
	}
}
