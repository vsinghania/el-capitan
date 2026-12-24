package postgres

import (
	"context"
	"time"

	"github.com/vsinghania/el-capitan/internal/dispatch"
	"gorm.io/gorm"
)

type repository struct {
	database *gorm.DB
}

func NewRepository(database *gorm.DB) dispatch.IPublicationRepository {
	return &repository{database: database}
}

func (repository *repository) ReserveNextPublication(ctx context.Context, reservationID string, reservationDuration time.Duration) (*dispatch.Publication, error) {
	var publication dispatch.Publication
	// SKIP LOCKED lets service instances select distinct unpublished rows.
	// The statement commits before the publisher starts network I/O.
	reservationQuery := repository.database.WithContext(ctx).Raw(`
		WITH next_dispatch AS (
			SELECT id
			FROM outbox
			WHERE published_at IS NULL AND cancelled_at IS NULL
			  AND NOT EXISTS (
			      SELECT 1 FROM tasks WHERE tasks.id = outbox.task_id AND tasks.tenant_id = outbox.tenant_id
			        AND task_deadline_at <= clock_timestamp()
			  )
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
		RETURNING pending.id AS dispatch_id, pending.task_id, pending.definition_version_id, pending.tenant_id, pending.reservation_id
	`, reservationID, reservationDuration.Milliseconds()).Scan(&publication)
	if reservationQuery.Error != nil || reservationQuery.RowsAffected == 0 {
		return nil, reservationQuery.Error
	}
	return &publication, nil
}

func (repository *repository) MarkPublished(ctx context.Context, publication dispatch.Publication) error {
	return repository.database.WithContext(ctx).Exec(`
		UPDATE outbox
		SET published_at = statement_timestamp(), last_confirmed_at = statement_timestamp(),
		    reservation_id = NULL, reserved_until = NULL
		WHERE tenant_id = ? AND id = ? AND reservation_id = ? AND published_at IS NULL
	`, publication.TenantID, publication.DispatchID, publication.ReservationID).Error
}
