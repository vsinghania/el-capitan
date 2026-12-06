package postgres

import (
	"context"
	"time"

	"github.com/vsinghania/workflow-engine/internal/dispatch"
	"gorm.io/gorm"
)

type repository struct {
	database *gorm.DB
}

func NewRepository(database *gorm.DB) dispatch.IPublicationRepository {
	return &repository{database: database}
}

func (repository *repository) Types(ctx context.Context) ([]string, error) {
	var types []string
	err := repository.database.WithContext(ctx).Table("task_definitions").Order("type").Pluck("type", &types).Error
	return types, err
}

func (repository *repository) Reserve(ctx context.Context, reservationID string, duration time.Duration) (*dispatch.Publication, error) {
	var publication dispatch.Publication
	// SKIP LOCKED lets service instances select distinct unpublished rows.
	// The statement commits before the publisher starts network I/O.
	reservation := repository.database.WithContext(ctx).Raw(`
		WITH next_dispatch AS (
			SELECT id
			FROM outbox
			WHERE published_at IS NULL
			  AND (reserved_until IS NULL OR reserved_until <= statement_timestamp())
			ORDER BY created_at, id
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE outbox AS pending
		SET reservation_id = ?,
		    reserved_until = clock_timestamp() + (? * interval '1 millisecond')
		FROM next_dispatch
		WHERE pending.id = next_dispatch.id
		RETURNING pending.id, pending.task_id, pending.task_type AS type, pending.reservation_id
	`, reservationID, duration.Milliseconds()).Scan(&publication)
	if reservation.Error != nil || reservation.RowsAffected == 0 {
		return nil, reservation.Error
	}
	return &publication, nil
}

func (repository *repository) Confirm(ctx context.Context, publication dispatch.Publication) error {
	return repository.database.WithContext(ctx).Exec(`
		UPDATE outbox
		SET published_at = clock_timestamp(), reservation_id = NULL, reserved_until = NULL
		WHERE id = ? AND reservation_id = ? AND published_at IS NULL
	`, publication.ID, publication.ReservationID).Error
}
