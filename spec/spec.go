// Package spec holds the storage format that Exyron programs in every language
// share. The format is described in FORMAT.md.
//
// Everything here except the Go files is a copy from the Node project. Do not
// edit it: see the readme of this repository for how it is renewed.
package spec

import (
	"embed"
	"fmt"
)

// Major and Minor are the version of the storage format that this code knows.
// Programs with different major versions cannot share a store.
const (
	Major = 1
	Minor = 0
)

//go:embed lua/*.lua
var scripts embed.FS

//go:embed sql/postgres.sql
var postgresSchema string

//go:embed sql/sqlite.sql
var sqliteSchema string

// Script returns the text of a Redis script by the name FORMAT.md gives it, such
// as "enqueueJob". The text must reach Redis unchanged, because Redis finds a
// script by its SHA-1.
func Script(name string) (string, error) {
	text, err := scripts.ReadFile("lua/" + name + ".lua")
	if err != nil {
		return "", fmt.Errorf("spec: no script %q: %w", name, err)
	}
	return string(text), nil
}

// PostgresSchema returns the statements that create the Postgres tables. Send
// them as one query without parameters.
func PostgresSchema() string { return postgresSchema }

// SQLiteSchema returns the statements that create the SQLite tables.
func SQLiteSchema() string { return sqliteSchema }
