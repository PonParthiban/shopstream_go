package migrations

import "embed"

// FS embeds all SQL up/down migration files for programmatic migration runners and tests.
//
//go:embed *.sql
var FS embed.FS
