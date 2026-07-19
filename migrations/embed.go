// Package migrations embeds the SQL migration files so they can be applied from
// any binary without shipping the .sql files separately.
package migrations

import "embed"

// FS holds the goose migration files.
//
//go:embed *.sql
var FS embed.FS
