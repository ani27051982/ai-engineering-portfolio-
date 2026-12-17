// Author: Animesh Kumar Dubey

// Package migrations embeds the numbered SQL migration files so the binary can
// apply them without the source tree (see internal/migrate).
package migrations

import "embed"

// FS holds every NNN_name.sql file of this directory.
//
//go:embed *.sql
var FS embed.FS
