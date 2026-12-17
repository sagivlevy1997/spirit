package checksum

import (
	"database/sql"
	"testing"

	"github.com/block/spirit/pkg/applier"
	"github.com/block/spirit/pkg/change"
	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/testutils"
	"github.com/block/spirit/pkg/utils"
	mysql "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The rule itself, without a database. Every refusal is a full second pass,
// which is the old behaviour, so each "false" row is a case where skipping
// would have given up detection the cap exists to keep.
func TestConfirmedRepairsSuffice(t *testing.T) {
	cases := []struct {
		name                 string
		repaired, unverified uint64
		max                  int
		want                 bool
	}{
		{"off by default: any repair still costs the full pass", 1, 0, 0, false},
		{"a negative cap is off, never 'unlimited'", 1, 0, -1, false},
		{"no repairs is not this rule's to pass", 0, 0, 10, false},
		{"one repair, re-read clean, under the cap", 1, 0, 10, true},
		{"exactly at the cap", 10, 0, 10, true},
		{"one over the cap: too many to call it a race", 11, 0, 10, false},
		{"a repair that did not re-read clean keeps the full pass", 3, 1, 10, false},
		{"all repairs unverified", 3, 3, 10, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, confirmedRepairsSuffice(tc.repaired, tc.unverified, tc.max))
		})
	}
}

// confirmedRepairsSetup builds a one-chunk table whose copy has one wrong row,
// the shape the checksum repairs and then re-reads clean.
func confirmedRepairsSetup(t *testing.T, name string) (*sql.DB, table.Chunker, change.Source) {
	t.Helper()
	newName, chkpnt := "_"+name+"_new", "_"+name+"_chkpnt"
	testutils.RunSQL(t, "DROP TABLE IF EXISTS "+name+", "+newName+", "+chkpnt)
	testutils.RunSQL(t, "CREATE TABLE "+name+" (a INT NOT NULL, b INT, c INT, PRIMARY KEY (a))")
	testutils.RunSQL(t, "CREATE TABLE "+newName+" (a INT NOT NULL, b INT, c INT, PRIMARY KEY (a))")
	testutils.RunSQL(t, "CREATE TABLE "+chkpnt+" (a INT)") // for binlog advancement
	testutils.RunSQL(t, "INSERT INTO "+name+" VALUES (1, 2, 3), (2, 2, 3), (3, 2, 3)")
	testutils.RunSQL(t, "INSERT INTO "+newName+" VALUES (1, 2, 3), (2, 9, 9), (3, 2, 3)") // one wrong row

	db, err := dbconn.New(testutils.DSN(), dbconn.NewDBConfig())
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(db) })

	t1 := table.NewTableInfo(db, "test", name)
	require.NoError(t, t1.SetInfo(t.Context()))
	t2 := table.NewTableInfo(db, "test", newName)
	require.NoError(t, t2.SetInfo(t.Context()))

	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	feed := change.NewBinlogClient(db, cfg.Addr, cfg.User, cfg.Passwd, applier.NewSingleTargetForTest(t, db), change.NewClientDefaultConfig())
	t.Cleanup(feed.Close)
	chunker, err := table.NewChunker(t1, table.ChunkerConfig{NewTable: t2})
	require.NoError(t, err)
	require.NoError(t, feed.AddSubscription(t1, t2, chunker))
	require.NoError(t, feed.Start(t.Context()))
	require.NoError(t, chunker.Open())
	return db, chunker, feed
}

// The pass count is read off DifferencesFound after Run. Run zeroes it before
// every further attempt, so a Run that ran a second (clean) pass ends at 0,
// and one that stopped after the repairing pass still holds that pass's count.
// The control case below is what makes that reading trustworthy: without it a
// counter that was never incremented would "prove" the skip.
func TestAFewRepairsThatReReadCleanEndTheChecksum(t *testing.T) {
	t.Run("with a cap, the repairing pass is the last one", func(t *testing.T) {
		db, chunker, feed := confirmedRepairsSetup(t, "confrep_t1")
		config := NewCheckerDefaultConfig()
		config.FixDifferences = true
		config.MaxConfirmedRepairs = 1
		checker, err := NewChecker([]*sql.DB{db}, chunker, []change.Source{feed}, config)
		require.NoError(t, err)
		require.NoError(t, checker.Run(t.Context()))

		single, ok := checker.(*SingleChecker)
		require.True(t, ok)
		assert.Equal(t, uint64(1), single.DifferencesFound(),
			"the checksum ran a second full pass although its only repair re-read clean and was under the cap")
		assert.Equal(t, uint64(0), single.UnverifiedDifferences())
		assertTablesMatch(t, db, "confrep_t1")
	})

	t.Run("without a cap, a second full pass still runs (control)", func(t *testing.T) {
		db, chunker, feed := confirmedRepairsSetup(t, "confrep_t2")
		config := NewCheckerDefaultConfig()
		config.FixDifferences = true
		checker, err := NewChecker([]*sql.DB{db}, chunker, []change.Source{feed}, config)
		require.NoError(t, err)
		require.NoError(t, checker.Run(t.Context()))

		single, ok := checker.(*SingleChecker)
		require.True(t, ok)
		assert.Equal(t, uint64(0), single.DifferencesFound(),
			"the default no longer runs the second pass; the cap is meant to be opt-in")
		assertTablesMatch(t, db, "confrep_t2")
	})

	t.Run("a negative cap is refused", func(t *testing.T) {
		db, chunker, feed := confirmedRepairsSetup(t, "confrep_t3")
		config := NewCheckerDefaultConfig()
		config.MaxConfirmedRepairs = -1
		_, err := NewChecker([]*sql.DB{db}, chunker, []change.Source{feed}, config)
		require.Error(t, err)
	})
}

// The skip must never leave a wrong row behind: the repair is what makes the
// tables equal, and the skip only decides whether to re-read them all again.
func assertTablesMatch(t *testing.T, db *sql.DB, name string) {
	t.Helper()
	var diff int
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM "+name+" o LEFT JOIN _"+name+"_new n USING (a) "+
			"WHERE n.a IS NULL OR NOT (o.b <=> n.b AND o.c <=> n.c)").Scan(&diff))
	assert.Zero(t, diff, "the copy still differs from the source after the checksum passed")
}
