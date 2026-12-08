//go:build cgo

package database

import (
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

// openSQLiteDialector returns the SQLite GORM dialector. The mattn SQLite
// driver requires cgo, so this file is only compiled in cgo-enabled builds
// (the test/verification environment has a C compiler). Production release
// builds use the pure-Go PostgreSQL/MySQL drivers and compile the !cgo
// counterpart instead.
func openSQLiteDialector(dsn string) (gorm.Dialector, error) {
	return sqlite.Open(dsn), nil
}

// OpenSQLiteDialector is the exported form used by local tooling
// (cmd/sessionstress) that wants to open a file-backed SQLite database.
func OpenSQLiteDialector(dsn string) gorm.Dialector {
	return sqlite.Open(dsn)
}
