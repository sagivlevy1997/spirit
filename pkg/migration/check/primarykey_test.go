package check

import (
	"log/slog"
	"testing"

	"github.com/block/spirit/pkg/statement"
	"github.com/block/spirit/pkg/table"
	"github.com/stretchr/testify/require"
)

func TestPrimaryKey(t *testing.T) {
	r := Resources{
		Statement: statement.MustNew("ALTER TABLE t1 DROP PRIMARY KEY")[0],
	}
	err := primaryKeyCheck(t.Context(), r, slog.Default())
	require.Error(t, err) // drop primary key, and nothing added back

	r.Statement = statement.MustNew("ALTER TABLE t1 ADD INDEX (anothercol)")[0]
	err = primaryKeyCheck(t.Context(), r, slog.Default())
	require.NoError(t, err) // safe modification
}

// pkCheck runs primaryKeyCheck against a table whose primary key is keyColumns.
func pkCheck(t *testing.T, alter string, keyColumns ...string) error {
	t.Helper()
	return primaryKeyCheck(t.Context(), Resources{
		Table:     &table.TableInfo{KeyColumns: keyColumns},
		Statement: statement.MustNew("ALTER TABLE t1 " + alter)[0],
	}, slog.Default())
}

// TestPrimaryKeyDirectionChange: re-adding the primary key on the same
// columns, in the same order, keeps every row's key and every uniqueness
// guarantee, so the migration still runs on the primary key.
func TestPrimaryKeyDirectionChange(t *testing.T) {
	require.NoError(t, pkCheck(t,
		"DROP PRIMARY KEY, ADD PRIMARY KEY (`metasite_id`,`version` DESC), ROW_FORMAT=COMPRESSED KEY_BLOCK_SIZE=8",
		"metasite_id", "version"))
	require.NoError(t, pkCheck(t, "DROP PRIMARY KEY, ADD PRIMARY KEY (a DESC, b ASC)", "a", "b"))
	require.NoError(t, pkCheck(t, "ADD PRIMARY KEY (`A`, b DESC), DROP PRIMARY KEY", "a", "B"),
		"column names are case-insensitive, and MySQL applies the DROP first wherever it sits")
}

// TestPrimaryKeyOnOtherColumnsIsDecidedAtSetup: a key on other columns can
// run on a key both tables share, and only the new table -- which does not
// exist at preflight -- can say whether there is one. So the check lets
// these through, and resolveSharedKey refuses the ones with no shared key
// before anything is copied (TestPrimaryKeyChangeWithoutASharedKey).
func TestPrimaryKeyOnOtherColumnsIsDecidedAtSetup(t *testing.T) {
	for _, tc := range []struct{ name, alter string }{
		{"different columns", "DROP PRIMARY KEY, ADD PRIMARY KEY (c)"},
		{"fewer columns", "DROP PRIMARY KEY, ADD PRIMARY KEY (a)"},
		{"more columns", "DROP PRIMARY KEY, ADD PRIMARY KEY (a, b, c)"},
		{"reordered columns", "DROP PRIMARY KEY, ADD PRIMARY KEY (b, a)"},
		{"with a column dropped", "DROP PRIMARY KEY, ADD PRIMARY KEY (b), DROP COLUMN a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, pkCheck(t, tc.alter, "a", "b"))
		})
	}
}

// TestPrimaryKeyChangesNothingCanRun: no key at all, or a key that cannot
// identify a row by whole columns, is refused before setup.
func TestPrimaryKeyChangesNothingCanRun(t *testing.T) {
	for _, tc := range []struct{ name, alter, want string }{
		{"drop without add", "DROP PRIMARY KEY", "add one back in the same statement"},
		{"drop without add, adding an index", "DROP PRIMARY KEY, ADD UNIQUE KEY u (a, b)", "add one back in the same statement"},
		{"prefix length", "DROP PRIMARY KEY, ADD PRIMARY KEY (a, b(10))", "whole columns"},
		{"expression", "DROP PRIMARY KEY, ADD PRIMARY KEY (a, (b + 1))", "whole columns"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := pkCheck(t, tc.alter, "a", "b")
			require.ErrorContains(t, err, "dropping primary key is not supported")
			require.ErrorContains(t, err, tc.want)
		})
	}
}

// TestPrimaryKeyCheckNeedsNoTable: nothing here reads the current key any
// more, so a missing TableInfo cannot turn a valid change into a refusal.
func TestPrimaryKeyCheckNeedsNoTable(t *testing.T) {
	err := primaryKeyCheck(t.Context(), Resources{
		Statement: statement.MustNew("ALTER TABLE t1 DROP PRIMARY KEY, ADD PRIMARY KEY (a, b DESC)")[0],
	}, slog.Default())
	require.NoError(t, err)
}
