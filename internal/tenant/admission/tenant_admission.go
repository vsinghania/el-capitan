// Package admission lets persistence adapters check a tenant's status inside
// the transaction that admits its work.
package admission

import (
	"database/sql"
	"errors"

	"github.com/vsinghania/el-capitan/internal/tenant"
	"gorm.io/gorm"
)

// RequireActive holds a share lock on the tenant until the transaction ends.
// Admissions of one tenant do not block each other, but a status change waits
// for them, and an admission that waited for a status change sees its result.
// Foreign-key checks take a weaker lock that a status change ignores.
func RequireActive(transaction *gorm.DB, owner tenant.TenantID) error {
	var status tenant.Status
	err := transaction.Raw("SELECT status FROM tenants WHERE id = ? FOR SHARE", owner).Row().Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return tenant.ErrNotFound
	}
	if err != nil {
		return err
	}
	return status.RequireActive()
}
