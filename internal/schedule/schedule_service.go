package schedule

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"github.com/vsinghania/el-capitan/internal/platform/identity"
	"github.com/vsinghania/el-capitan/internal/platform/jsondocument"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
)

type Dependencies struct {
	Repository IScheduleRepository
	Runs       IRunPreparer
	ParseCron  ParseCron
	NewID      func() string
}

type scheduleService struct {
	dependencies Dependencies
	timetable    timetable
	maxPerTenant int
}

func NewService(dependencies Dependencies, options ServiceOptions) (IService, error) {
	if dependencies.Repository == nil || dependencies.Runs == nil || dependencies.ParseCron == nil || dependencies.NewID == nil {
		return nil, errors.New("schedule service requires persistence, a run preparer, a cron parser and an ID generator")
	}
	if err := options.Validate(); err != nil {
		return nil, err
	}
	return &scheduleService{
		dependencies: dependencies,
		timetable:    timetable{parseCron: dependencies.ParseCron},
		maxPerTenant: options.MaxPerTenant,
	}, nil
}

func (service *scheduleService) Create(ctx context.Context, owner tenant.TenantContext, request CreateRequest) (Schedule, bool, error) {
	if !owner.ValidExecutionTenant() || !identity.ValidIdempotencyKey(request.Key) {
		return Schedule{}, false, ErrInvalidRequest
	}
	draft, err := newDraft(owner, request)
	if err != nil {
		return Schedule{}, false, err
	}
	fingerprint, err := creationFingerprint(draft, request.Timing.Delay)
	if err != nil {
		return Schedule{}, false, err
	}
	existing, stored, found, err := service.dependencies.Repository.FindCreation(ctx, owner, request.Key)
	if err != nil {
		return Schedule{}, false, err
	}
	if found {
		return replayed(existing, stored, fingerprint)
	}
	if err := service.checkTarget(ctx, owner, draft); err != nil {
		return Schedule{}, false, err
	}

	draft.ID = service.dependencies.NewID()
	creation := Creation{Key: request.Key, Fingerprint: fingerprint, MaxPerTenant: service.maxPerTenant}
	schedule, stored, created, err := service.dependencies.Repository.Create(ctx, owner, creation, func(now time.Time) (Schedule, error) {
		if draft.expired(now) {
			return Schedule{}, ErrInvalidRequest
		}
		if draft.Type == TypeOnce {
			return service.timetable.scheduleOnce(draft, request.Timing.Delay, now)
		}
		return service.timetable.activate(draft, now)
	})
	if err != nil || created {
		return schedule, created, err
	}
	return replayed(schedule, stored, fingerprint)
}

func replayed(existing Schedule, stored, requested string) (Schedule, bool, error) {
	if stored != requested {
		return Schedule{}, false, ErrConflict
	}
	return existing, false, nil
}

// newDraft validates the declaration. A one-time draft with a delay has no run
// time until creation reads PostgreSQL's clock.
func newDraft(owner tenant.TenantContext, request CreateRequest) (Schedule, error) {
	draft := Schedule{
		Key:        Key{TenantID: owner.TenantID},
		Name:       request.Name,
		Definition: request.Definition,
		Type:       request.Type,
		StartsAt:   databaseTime(request.StartsAt),
		EndsAt:     databaseTime(request.EndsAt),
	}
	if draft.Type == TypeCron {
		draft.Cron = CronTiming{Timezone: DefaultTimezone, Overlap: OverlapSkip, Misfire: MisfireSkip}
	}
	if err := request.Timing.applyTo(&draft); err != nil {
		return Schedule{}, err
	}
	var err error
	if draft.Input, err = canonicalInput(request.Input); err != nil {
		return Schedule{}, err
	}
	if draft.Type == TypeOnce {
		if err := request.Timing.validateOnceCreation(); err != nil {
			return Schedule{}, err
		}
	}
	return draft, draft.validate()
}

// creationFingerprint covers the resolved declaration, so omitting a field and
// supplying its default identify the same request. Stored fingerprints must stay
// valid, so the members of an existing type cannot change. A one-time schedule
// contributes its requested timing and never the time that a delay resolved to.
func creationFingerprint(draft Schedule, delay *time.Duration) (string, error) {
	declaration := []any{
		draft.Name, draft.Definition.Name, draft.Definition.Version, json.RawMessage(draft.Input), draft.Type,
	}
	switch {
	case draft.Type != TypeOnce:
		declaration = append(declaration, draft.Cron, draft.Interval, draft.StartsAt, draft.EndsAt)
	case delay != nil:
		declaration = append(declaration, "delay_ms", delay.Milliseconds())
	default:
		declaration = append(declaration, "run_at", draft.RunAt)
	}
	payload, err := json.Marshal(declaration)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:]), nil
}

// checkTarget applies run admission's own version, input and policy rules.
func (service *scheduleService) checkTarget(ctx context.Context, owner tenant.TenantContext, schedule Schedule) error {
	_, err := service.dependencies.Runs.Prepare(ctx, owner, workflowrun.PrepareRequest{
		Definition: schedule.Definition,
		Input:      schedule.Input,
	})
	return err
}

func (service *scheduleService) Get(ctx context.Context, owner tenant.TenantContext, id string) (Schedule, error) {
	key, err := scheduleKey(owner, id)
	if err != nil {
		return Schedule{}, err
	}
	return service.dependencies.Repository.Get(ctx, key)
}

func (service *scheduleService) List(ctx context.Context, owner tenant.TenantContext, query Query) (Page, error) {
	if !owner.ValidExecutionTenant() || query.Limit < 0 || query.Limit > 100 ||
		query.AfterID != "" && !identity.ValidDurableIdentifier(query.AfterID) {
		return Page{}, ErrInvalidRequest
	}
	limit := query.Limit
	if limit == 0 {
		limit = 25
	}
	query.Limit = limit + 1
	items, err := service.dependencies.Repository.List(ctx, owner, query)
	if err != nil {
		return Page{}, err
	}
	page := Page{Items: items}
	if len(items) > limit {
		page.Items = items[:limit]
		page.NextAfterID = items[limit-1].ID
	}
	return page, nil
}

func (service *scheduleService) Update(ctx context.Context, owner tenant.TenantContext, id string, update Update) (Schedule, error) {
	key, err := scheduleKey(owner, id)
	if err != nil {
		return Schedule{}, err
	}
	if update.Input != nil {
		if update.Input, err = canonicalInput(update.Input); err != nil {
			return Schedule{}, err
		}
	}
	observed, err := service.dependencies.Repository.Get(ctx, key)
	if err != nil {
		return Schedule{}, err
	}
	if err := observed.terminalError(); err != nil {
		return Schedule{}, err
	}
	proposed, err := update.applyTo(observed)
	if err != nil {
		return Schedule{}, err
	}
	retargeted := update.Definition != nil || update.Input != nil
	if retargeted {
		// Resolve definitions before taking the schedule's lock.
		if err := service.checkTarget(ctx, owner, proposed); err != nil {
			return Schedule{}, service.rejectTarget(ctx, key, err)
		}
	}
	return service.dependencies.Repository.Change(ctx, key, func(ctx context.Context, tx ITransaction, current Schedule, now time.Time) (Schedule, bool, error) {
		if err := current.requireChangeable(now); err != nil {
			return current, false, err
		}
		merged, err := update.applyTo(current)
		if err != nil {
			return current, false, err
		}
		if retargeted {
			if !merged.targets(proposed.Definition, proposed.Input) {
				return current, false, ErrChanged
			}
			merged.LastError = ""
		}
		var lastFinishedAt *time.Time
		if changesAwaitedInterval(current, merged) {
			if lastFinishedAt, err = tx.LastRunFinishedAt(ctx); err != nil {
				return current, false, err
			}
		}
		revised, err := service.timetable.revise(current, merged, now, lastFinishedAt)
		return revised, true, err
	})
}

// rejectTarget prefers a terminal state to the target's own error, because the
// schedule can complete or expire while its target is being resolved.
func (service *scheduleService) rejectTarget(ctx context.Context, key Key, targetErr error) error {
	_, err := service.dependencies.Repository.Change(ctx, key, func(_ context.Context, _ ITransaction, current Schedule, now time.Time) (Schedule, bool, error) {
		return current, false, current.requireChangeable(now)
	})
	if err != nil {
		return err
	}
	return targetErr
}

func (service *scheduleService) Pause(ctx context.Context, owner tenant.TenantContext, id string) (Schedule, error) {
	key, err := scheduleKey(owner, id)
	if err != nil {
		return Schedule{}, err
	}
	return service.dependencies.Repository.Change(ctx, key, func(_ context.Context, _ ITransaction, current Schedule, now time.Time) (Schedule, bool, error) {
		if err := current.requireChangeable(now); err != nil {
			return current, false, err
		}
		if current.Status == StatusPaused {
			return current, false, nil
		}
		return service.timetable.pause(current, now, ""), true, nil
	})
}

func (service *scheduleService) Resume(ctx context.Context, owner tenant.TenantContext, id string) (Schedule, error) {
	key, err := scheduleKey(owner, id)
	if err != nil {
		return Schedule{}, err
	}
	return service.dependencies.Repository.Change(ctx, key, func(ctx context.Context, tx ITransaction, current Schedule, now time.Time) (Schedule, bool, error) {
		if err := current.requireChangeable(now); err != nil {
			return current, false, err
		}
		if current.Status == StatusActive {
			return current, false, nil
		}
		lastRunActive, err := isLastRunActive(ctx, tx, current)
		if err != nil {
			return current, false, err
		}
		resumed, err := service.timetable.resume(current, now, lastRunActive)
		return resumed, true, err
	})
}

func isLastRunActive(ctx context.Context, tx ITransaction, schedule Schedule) (bool, error) {
	if schedule.LastRunID == "" {
		return false, nil
	}
	finishedAt, err := tx.LastRunFinishedAt(ctx)
	return finishedAt == nil, err
}

func (service *scheduleService) Delete(ctx context.Context, owner tenant.TenantContext, id string) error {
	key, err := scheduleKey(owner, id)
	if err != nil {
		return err
	}
	return service.dependencies.Repository.Delete(ctx, key)
}

func scheduleKey(owner tenant.TenantContext, id string) (Key, error) {
	if !owner.ValidExecutionTenant() || !identity.ValidDurableIdentifier(id) {
		return Key{}, ErrInvalidRequest
	}
	return Key{TenantID: owner.TenantID, ID: id}, nil
}

func canonicalInput(raw []byte) ([]byte, error) {
	input, err := jsondocument.Canonicalize(raw)
	if err != nil {
		return nil, ErrInvalidInput
	}
	return input, nil
}
