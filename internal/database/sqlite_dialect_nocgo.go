//go:build !cgo

package database

import (
	"errors"

	"gorm.io/gorm"
)

// openSQLiteDialector is the CGO-disabled fallback. PostgreSQL and MySQL
// remain fully supported in static CGO_ENABLED=0 release builds; selecting
// the sqlite database type at runtime reports a clear error instead of
// failing the whole build.
func openSQLiteDialector(_ string) (gorm.Dialector, error) {
	return nil, errors.New("sqlite database type requires a cgo-enabled build (CGO_ENABLED=1 with a C compiler)")
}

// OpenSQLiteDialector exists so tooling packages compile under CGO=0; callers
// that actually open SQLite must run in a cgo-enabled build.
func OpenSQLiteDialector(_ string) gorm.Dialector {
	return nil
}
