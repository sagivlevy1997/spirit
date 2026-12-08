package migration

import (
	"bytes"
	"database/sql"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/block/spirit/pkg/sentinel"
	"github.com/block/spirit/pkg/status"
	"github.com/block/spirit/pkg/testutils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// articleTranslation is the shape this came from: a tenant-scoped table whose
// primary key loses its tenant column. Its keys lead with tenant_id until the
// first migration rebuilds them without it.
const articleTranslation = `CREATE TABLE %s (
	tenant_id int NOT NULL,
	entity_id varchar(36) NOT NULL,
	locale varchar(8) NOT NULL,
	articleId varchar(36) NOT NULL,
	payload varchar(64) NOT NULL,
	PRIMARY KEY (tenant_id, entity_id),
	UNIQUE KEY locale_articleId_idx (tenant_id, locale, articleId),
	KEY articleId_locale_idx (tenant_id, articleId, locale)
)`

// The two migrations a primary key change takes when the new key is not yet
// unique in the old table: first make it unique there (a plain spirit
// migration, on the primary key), then change the key (on the shared key).
const (
	addSharedKey = "ADD UNIQUE KEY entity_id_uq (entity_id), " +
		"DROP KEY locale_articleId_idx, ADD UNIQUE KEY locale_articleId_idx (locale, articleId), " +
		"DROP KEY articleId_locale_idx, ADD KEY articleId_locale_idx (articleId, locale)"
	narrowPrimaryKey = "DROP COLUMN tenant_id, DROP PRIMARY KEY, ADD PRIMARY KEY (entity_id), DROP KEY entity_id_uq"
)

// waitForFirstChunk holds the writes until a chunk has landed in the new
// table. Before any chunk is dispatched the engine buffers every change; a
// later change to the same key can then be dropped as above the high
// watermark, and the stale buffered one resurrects the row at the final
// flush. The checksum repairs it. That is the engine on a migration that
// changes no key at all (measured on d7eea53 with ENGINE=InnoDB and these
// writes: one repair, every run), so writes that race the first chunk would
// make "no repairs" a test of something else.
func waitForFirstChunk(t *testing.T, db *sql.DB, name string) {
	t.Helper()
	require.Eventually(t, func() bool {
		var n int
		return db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM _"+name+"_new").Scan(&n) == nil && n > 0
	}, 60*time.Second, time.Millisecond, "the first chunk should land in the new table")
}

// syncLog is a log sink the runner's goroutines write to while the test reads
// it. A bare bytes.Buffer is a data race under -race: the status goroutine is
// still logging when Run returns, and the race detector then fails whichever
// tests happen to be running.
type syncLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *syncLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *syncLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

func logTo(m *Runner) *syncLog {
	l := &syncLog{}
	m.SetLogger(slog.New(slog.NewTextHandler(l, &slog.HandlerOptions{Level: slog.LevelInfo})))
	return l
}

// writeRows is how many rows the tests that write mid-copy seed: enough that
// one copy thread is still copying when the last write lands, under -race
// and a parallel suite too. At 5,000 the copy finished first under -race.
const writeRows = 20000

func seedArticleTranslation(t *testing.T, tables ...string) {
	t.Helper()
	seedArticleTranslationWith(t, func(stmt string) { testutils.RunSQL(t, stmt) }, 5000, tables...)
}

func seedArticleTranslationWith(t *testing.T, run func(string), rows int, tables ...string) {
	t.Helper()
	for batch := range rows / 500 {
		var rows []string
		for i := batch * 500; i < (batch+1)*500; i++ {
			rows = append(rows, fmt.Sprintf("(%d, 'e-%05d', 'l%d', 'a-%05d', 'seed_%d')", i%37, i, i%5, i, i))
		}
		for _, table := range tables {
			run(fmt.Sprintf("INSERT INTO %s VALUES %s", table, strings.Join(rows, ",")))
		}
	}
}

// TestSharedKeyNarrowsThePrimaryKey is the end-to-end claim: a primary key
// moved onto other columns copies, applies and checksums on a key both
// tables share, and ends holding exactly the rows a twin that nobody
// migrated holds after the same writes.
//
// The writes land mid-copy and include an UPDATE that changes a row's
// entity_id -- the shared key -- so the applier has to delete the row
// under its old key and insert it under the new one.
//
// The move changes articleId as well. A move that keeps it collides, in the
// new table, with the not-yet-deleted old row on UNIQUE (locale, articleId):
// the copier's INSERT IGNORE skips the moved row, the binlog skipped it as
// above the high watermark, and the checksum has to put it back. That is
// the engine with the primary key untouched, too (measured: 3-5 repairs and
// ~1,000 rows per run on a table that only changed ROW_FORMAT), so it
// would make "no repairs" a test of something else. The variant that keeps
// articleId still runs, asserting only that the result is right.
func TestSharedKeyNarrowsThePrimaryKey(t *testing.T) {
	t.Parallel()
	t.Run("unbuffered", func(t *testing.T) { testSharedKeyNarrowsThePrimaryKey(t, "skn_u", false, false) })
	t.Run("buffered", func(t *testing.T) { testSharedKeyNarrowsThePrimaryKey(t, "skn_b", true, false) })
	t.Run("moves that collide on a unique key", func(t *testing.T) { testSharedKeyNarrowsThePrimaryKey(t, "skn_c", true, true) })
}

func testSharedKeyNarrowsThePrimaryKey(t *testing.T, name string, enableBuffered, moveKeepsArticleID bool) {
	// Its own schema, because the cutover is deferred the way production
	// defers it, and the sentinel table that holds it is per schema.
	dbName, db := testutils.CreateUniqueTestDatabase(t)
	run := func(stmt string) { testutils.RunSQLInDatabase(t, dbName, stmt) }
	run(fmt.Sprintf(articleTranslation, name))
	run(fmt.Sprintf(articleTranslation, name+"_twin"))
	seedArticleTranslationWith(t, run, writeRows, name, name+"_twin")

	m1 := NewTestRunner(t, name, addSharedKey, WithDBName(dbName), WithBuffered(enableBuffered), WithTestThrottler())
	require.NoError(t, m1.Run(t.Context()))
	require.NoError(t, m1.Close())

	m := NewTestRunner(t, name, narrowPrimaryKey,
		WithDBName(dbName),
		WithBuffered(enableBuffered),
		WithTestThrottler(),
		WithThreads(1), // slow enough that the writes all land mid-copy
		WithDeferCutOver(),
		WithRespectSentinel())
	logged := logTo(m)

	both := func(format string, args ...any) {
		stmt := fmt.Sprintf(format, args...)
		_, err := db.ExecContext(t.Context(), fmt.Sprintf(stmt, name))
		require.NoError(t, err)
		_, err = db.ExecContext(t.Context(), fmt.Sprintf(stmt, name+"_twin"))
		require.NoError(t, err)
	}
	done := make(chan error, 1)
	go func() { done <- m.Run(t.Context()) }()

	// The writes start once the copy has, and end before the cutover: it
	// waits on the sentinel, which is dropped only once they are all in.
	// Under a loaded test run the copy can otherwise finish first and the
	// applier is never exercised.
	waitForFirstChunk(t, db, name)
	for i := range 100 {
		both("INSERT INTO %%s (tenant_id, entity_id, locale, articleId, payload) VALUES (%d, 'n-%05d', 'lx', 'n-%05d', 'new_%d')", i%37, i, i, i)
		both("UPDATE %%s SET payload = 'upd_%d' WHERE entity_id = 'e-%05d'", i, (i*197)%writeRows)
		if moveKeepsArticleID {
			both("UPDATE %%s SET entity_id = 'm-%05d' WHERE entity_id = 'e-%05d'", i, (i*389+11)%writeRows)
		} else {
			both("UPDATE %%s SET entity_id = 'm-%05d', articleId = 'm-%05d' WHERE entity_id = 'e-%05d'", i, i, (i*389+11)%writeRows)
		}
		both("DELETE FROM %%s WHERE entity_id = 'e-%05d'", (i*131+7)%writeRows)
	}
	// Still copying means every write is in before the checksum starts, so
	// a repair can only be the copy or the applier getting a row wrong. A
	// checksum that overlaps the writes can also repair apply lag -- the
	// engine counts that as a difference -- so then repairs prove nothing.
	writesBeforeChecksum := m.status.Get() == status.CopyRows
	require.Eventually(t, func() bool {
		var n int
		_ = db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
			dbName, sentinel.TableName).Scan(&n)
		return n > 0
	}, 60*time.Second, 10*time.Millisecond, "the sentinel table should exist while the cutover waits")
	run("DROP TABLE " + sentinel.TableName)
	require.NoError(t, <-done)
	require.False(t, m.usedInstantDDL, "INSTANT DDL skips the copier, so this test proves nothing")
	require.False(t, m.usedInplaceDDL, "INPLACE DDL skips the copier, so this test proves nothing")
	output := logged.String()
	require.NoError(t, m.Close())

	assert.Contains(t, output, "copying on a key both tables share")
	assert.Contains(t, output, "old-table-index=entity_id_uq")
	assert.Contains(t, output, "new-table-index=PRIMARY")

	var tbl, ddl string
	require.NoError(t, db.QueryRowContext(t.Context(), "SHOW CREATE TABLE "+name).Scan(&tbl, &ddl))
	assert.Contains(t, ddl, "PRIMARY KEY (`entity_id`)")
	assert.NotContains(t, ddl, "tenant_id")
	assert.NotContains(t, ddl, "entity_id_uq")

	fingerprint := func(table string) string {
		var count int
		var sum string
		require.NoError(t, db.QueryRowContext(t.Context(), fmt.Sprintf(
			"SELECT COUNT(*), COALESCE(BIT_XOR(CRC32(CONCAT_WS('#', entity_id, locale, articleId, payload))), 0) FROM %s", table),
		).Scan(&count, &sum))
		return fmt.Sprintf("%d rows, %s", count, sum)
	}
	assert.Equal(t, fingerprint(name+"_twin"), fingerprint(name),
		"the migrated table must hold exactly what the twin holds after the same writes")
	if moveKeepsArticleID {
		return // repairs expected; see the test's doc
	}
	require.True(t, writesBeforeChecksum,
		"the copy finished before the writes did, so a repair here could be apply lag; slow the copy")
	assert.NotContains(t, output, "chunk verification failed",
		"the checksum had to repair a chunk: the copy or the applier wrote something else under the shared key")
}

// TestSharedKeyWidensThePrimaryKey: the other direction. The old primary key
// stays the migration's key -- the copy reads the old table exactly as it
// always does -- and the new table finds rows by the UNIQUE KEY that keeps
// it unique there, not by its new primary key.
func TestSharedKeyWidensThePrimaryKey(t *testing.T) {
	t.Parallel()
	create := `CREATE TABLE %s (
		id int NOT NULL AUTO_INCREMENT,
		version int NOT NULL,
		payload varchar(64) NOT NULL,
		PRIMARY KEY (id)
	)`
	const name = "skw"
	dbName, db := testutils.CreateUniqueTestDatabase(t)
	run := func(stmt string) { testutils.RunSQLInDatabase(t, dbName, stmt) }
	run(fmt.Sprintf(create, name))
	run(fmt.Sprintf(create, name+"_twin"))
	for batch := range writeRows / 500 {
		var rows []string
		for i := batch * 500; i < (batch+1)*500; i++ {
			rows = append(rows, fmt.Sprintf("(%d, %d, 'seed_%d')", i+1, i%7, i))
		}
		for _, table := range []string{name, name + "_twin"} {
			run(fmt.Sprintf("INSERT INTO %s VALUES %s", table, strings.Join(rows, ",")))
		}
	}

	m := NewTestRunner(t, name, "DROP PRIMARY KEY, ADD PRIMARY KEY (id, version), ADD UNIQUE KEY id_uq (id)",
		WithDBName(dbName),
		WithTestThrottler(),
		WithThreads(1), // slow enough that the writes all land mid-copy
		WithDeferCutOver(),
		WithRespectSentinel())
	logged := logTo(m)
	both := func(format string, args ...any) {
		stmt := fmt.Sprintf(format, args...)
		_, err := db.ExecContext(t.Context(), fmt.Sprintf(stmt, name))
		require.NoError(t, err)
		_, err = db.ExecContext(t.Context(), fmt.Sprintf(stmt, name+"_twin"))
		require.NoError(t, err)
	}
	done := make(chan error, 1)
	go func() { done <- m.Run(t.Context()) }()
	waitForFirstChunk(t, db, name)
	for i := range 100 {
		both("INSERT INTO %%s VALUES (%d, %d, 'new_%d')", writeRows+1000+i, i%7, i)
		both("UPDATE %%s SET payload = 'upd_%d', version = version + 100 WHERE id = %d", i, (i*197)%writeRows+1)
		both("DELETE FROM %%s WHERE id = %d", (i*131+7)%writeRows+1)
	}
	writesBeforeChecksum := m.status.Get() == status.CopyRows // see testSharedKeyNarrowsThePrimaryKey
	require.Eventually(t, func() bool {
		var n int
		_ = db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
			dbName, sentinel.TableName).Scan(&n)
		return n > 0
	}, 60*time.Second, 10*time.Millisecond, "the sentinel table should exist while the cutover waits")
	run("DROP TABLE " + sentinel.TableName)
	require.NoError(t, <-done)
	output := logged.String()
	require.NoError(t, m.Close())

	assert.Contains(t, output, "old-table-index=PRIMARY")
	assert.Contains(t, output, "new-table-index=id_uq")
	var tbl, ddl string
	require.NoError(t, db.QueryRowContext(t.Context(), "SHOW CREATE TABLE "+name).Scan(&tbl, &ddl))
	assert.Contains(t, ddl, "PRIMARY KEY (`id`,`version`)")
	fingerprint := func(table string) string {
		var count int
		var sum string
		require.NoError(t, db.QueryRowContext(t.Context(), fmt.Sprintf(
			"SELECT COUNT(*), COALESCE(BIT_XOR(CRC32(CONCAT_WS('#', id, version, payload))), 0) FROM %s", table),
		).Scan(&count, &sum))
		return fmt.Sprintf("%d rows, %s", count, sum)
	}
	assert.Equal(t, fingerprint(name+"_twin"), fingerprint(name))
	require.True(t, writesBeforeChecksum,
		"the copy finished before the writes did, so a repair here could be apply lag; slow the copy")
	assert.NotContains(t, output, "chunk verification failed")
}

// TestSharedKeyFollowsAnImplicitlyNarrowedKey: DROP COLUMN takes the column
// out of every key it is in, the primary key included, with no PRIMARY KEY
// clause in the statement. The key is read from the altered table, so this
// is found and run on the shared key like an explicit change.
func TestSharedKeyFollowsAnImplicitlyNarrowedKey(t *testing.T) {
	t.Parallel()
	const name = "skimp"
	tt := testutils.NewTestTable(t, name, fmt.Sprintf(articleTranslation, name))
	seedArticleTranslation(t, name)
	m1 := NewTestRunner(t, name, addSharedKey)
	require.NoError(t, m1.Run(t.Context()))
	require.NoError(t, m1.Close())

	m := NewTestRunner(t, name, "DROP COLUMN tenant_id")
	logged := logTo(m)
	require.NoError(t, m.Run(t.Context()))
	output := logged.String()
	require.NoError(t, m.Close())
	if m.usedInstantDDL || m.usedInplaceDDL {
		t.Skip("the server ran this DROP COLUMN itself, so spirit never copied")
	}
	assert.Contains(t, output, "old-table-index=entity_id_uq")
	var count int
	require.NoError(t, tt.DB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM "+name).Scan(&count))
	assert.Equal(t, 5000, count)
}

// TestPrimaryKeyChangeWithoutASharedKey: with no key unique in both tables
// there is no way to match a row in one to its row in the other, so the run
// fails at setup -- having copied nothing -- and leaves no new table and no
// checkpoint behind for the next attempt to trip over.
func TestPrimaryKeyChangeWithoutASharedKey(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, create, alter string }{
		{"skx_reorder", `CREATE TABLE %s (a int NOT NULL, b int NOT NULL, PRIMARY KEY (a, b))`,
			"DROP PRIMARY KEY, ADD PRIMARY KEY (b, a)"},
		{"skx_narrow", fmt.Sprintf(articleTranslation, "%s"), narrowPrimaryKey[:strings.Index(narrowPrimaryKey, ", DROP KEY entity_id_uq")]},
		{"skx_nullable", `CREATE TABLE %s (id int NOT NULL, c int NULL, UNIQUE KEY c_uq (c), PRIMARY KEY (id))`,
			"DROP PRIMARY KEY, MODIFY c int NOT NULL, ADD PRIMARY KEY (c)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tt := testutils.NewTestTable(t, tc.name, fmt.Sprintf(tc.create, tc.name))
			if strings.Contains(tc.create, "tenant_id") {
				seedArticleTranslation(t, tc.name)
			} else if strings.Contains(tc.create, "c int NULL") {
				testutils.RunSQL(t, fmt.Sprintf("INSERT INTO %s VALUES (1, 1), (2, 2), (3, 3)", tc.name))
			} else {
				testutils.RunSQL(t, fmt.Sprintf("INSERT INTO %s VALUES (1, 1), (1, 2), (2, 1)", tc.name))
			}
			m := NewTestRunner(t, tc.name, tc.alter)
			err := m.Run(t.Context())
			require.ErrorContains(t, err, "no unique key on the same NOT NULL columns exists in both the old and the new table")
			require.NoError(t, m.Close())

			var leftovers int
			require.NoError(t, tt.DB.QueryRowContext(t.Context(),
				"SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME IN (?, ?)",
				"_"+tc.name+"_new", "_"+tc.name+"_chkpnt").Scan(&leftovers))
			require.Zero(t, leftovers, "a refused run must not leave a new table or a checkpoint behind")
		})
	}
}
