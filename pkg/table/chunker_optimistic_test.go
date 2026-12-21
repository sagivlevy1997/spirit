package table

import (
	"database/sql"
	"log/slog"
	"testing"
	"time"

	"github.com/block/spirit/pkg/testutils"
	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/require"
)

func TestOptimisticChunkerBasic(t *testing.T) {
	t1 := &TableInfo{
		minValue:          Datum{Val: int64(1), Tp: signedType},
		maxValue:          Datum{Val: int64(1000000), Tp: signedType},
		EstimatedRows:     1000000,
		SchemaName:        "test",
		TableName:         "t1",
		QuotedTableName:   "`t1`",
		KeyColumns:        []string{"id"},
		keyColumnsMySQLTp: []string{"int"},
		keyDatums:         []datumTp{signedType},
		KeyIsAutoInc:      true,
		Columns:           []string{"id", "name"},
	}
	t1.statisticsLastUpdated = time.Now()
	chunker := &chunkerOptimistic{
		Ti:                t1,
		dynamicChunkSizer: dynamicChunkSizer{ChunkerTarget: ChunkerDefaultTarget},
		logger:            slog.Default(),
	}
	chunker.SetDynamicChunking(false)

	require.NoError(t, t1.PrimaryKeyIsMemoryComparable())
	t1.keyColumnsMySQLTp[0] = "varchar"
	t1.keyDatums[0] = unknownType
	require.Error(t, t1.PrimaryKeyIsMemoryComparable())
	t1.keyColumnsMySQLTp[0] = "bigint"
	t1.keyDatums[0] = signedType
	require.NoError(t, t1.PrimaryKeyIsMemoryComparable())

	require.Equal(t, "`t1`", t1.QuotedTableName)

	require.NoError(t, chunker.Open())
	require.Error(t, chunker.Open()) // can't open twice.
	// We haven't claimed any range yet (chunkPtr is Nil and there's no
	// resume checkpoint). Per the contract — "if there is any ambiguity,
	// it's important to return FALSE" — this returns FALSE so the binlog
	// applier buffers the change rather than silently dropping it. See
	// issue #746.
	require.False(t, chunker.KeyAboveHighWatermark(1))

	_, err := chunker.Next()
	require.NoError(t, err)

	require.True(t, chunker.KeyAboveHighWatermark(100)) // we are at 1

	_, err = chunker.Next()
	require.NoError(t, err)

	require.False(t, chunker.KeyAboveHighWatermark(100)) // we are at 1001

	for range 999 {
		_, err = chunker.Next()
		require.NoError(t, err)
	}

	// The last chunk.
	_, err = chunker.Next()
	require.NoError(t, err)

	_, err = chunker.Next()
	require.Error(t, err) // err: table is read.
	require.Equal(t, "table is read", err.Error())

	require.NoError(t, chunker.Close())
}

func TestLowWatermark(t *testing.T) {
	t1 := newTableInfo4Test("test", "t1")
	t1.minValue = Datum{Val: int64(1), Tp: signedType}
	t1.maxValue = Datum{Val: int64(1000000), Tp: signedType}
	t1.EstimatedRows = 1000000
	t1.KeyColumns = []string{"id"}
	t1.keyColumnsMySQLTp = []string{"bigint"}
	t1.keyDatums = []datumTp{signedType}
	t1.KeyIsAutoInc = true
	t1.Columns = []string{"id", "name"}

	require.NoError(t, t1.PrimaryKeyIsMemoryComparable())
	chunker := &chunkerOptimistic{
		Ti:                t1,
		dynamicChunkSizer: dynamicChunkSizer{ChunkerTarget: ChunkerDefaultTarget},
		watermarkTracker:  watermarkTracker{lowerBoundWatermarkMap: make(map[string]*Chunk)},
		logger:            slog.Default(),
	}
	chunker.SetDynamicChunking(false)

	require.NoError(t, chunker.Open())

	_, err := chunker.GetLowWatermark()
	require.Error(t, err)

	chunk, err := chunker.Next()
	require.NoError(t, err)
	require.Equal(t, "`id` < 1", chunk.String()) // first chunk
	_, err = chunker.GetLowWatermark()
	require.Error(t, err) // no feedback yet.
	chunker.Feedback(chunk, time.Second, 1)
	_, err = chunker.GetLowWatermark()
	require.Error(t, err) // there has been feedback, but watermark is not ready after first chunk.

	chunk, err = chunker.Next()
	require.NoError(t, err)
	require.Equal(t, "`id` >= 1 AND `id` < 1001", chunk.String()) // first chunk
	chunker.Feedback(chunk, time.Second, 1)
	watermark, err := chunker.GetLowWatermark()
	require.NoError(t, err)
	require.JSONEq(t, "{\"Key\":[\"id\"],\"ChunkSize\":1000,\"LowerBound\":{\"Value\": [\"1\"],\"Inclusive\":true},\"UpperBound\":{\"Value\": [\"1001\"],\"Inclusive\":false}}", watermark)

	// Check key w.r.t. watermark
	require.False(t, chunker.KeyAboveHighWatermark(1000))
	require.True(t, chunker.KeyAboveHighWatermark(1001))
	require.True(t, chunker.KeyBelowLowWatermark(1000)) // 1000 is done, so this is below.
	require.False(t, chunker.KeyBelowLowWatermark(1001))

	chunk, err = chunker.Next()
	require.NoError(t, err)
	require.Equal(t, "`id` >= 1001 AND `id` < 2001", chunk.String()) // first chunk
	// Check KeyBelowLowWatermark before and after feedback.
	require.False(t, chunker.KeyBelowLowWatermark(1001))
	chunker.Feedback(chunk, time.Second, 1)
	require.True(t, chunker.KeyBelowLowWatermark(1001))
	watermark, err = chunker.GetLowWatermark()
	require.NoError(t, err)
	require.JSONEq(t, "{\"Key\":[\"id\"],\"ChunkSize\":1000,\"LowerBound\":{\"Value\": [\"1001\"],\"Inclusive\":true},\"UpperBound\":{\"Value\": [\"2001\"],\"Inclusive\":false}}", watermark)

	chunkAsync1, err := chunker.Next()
	require.NoError(t, err)
	require.Equal(t, "`id` >= 2001 AND `id` < 3001", chunkAsync1.String())
	require.False(t, chunker.KeyBelowLowWatermark(2001))

	chunkAsync2, err := chunker.Next()
	require.NoError(t, err)
	require.Equal(t, "`id` >= 3001 AND `id` < 4001", chunkAsync2.String())
	require.False(t, chunker.KeyBelowLowWatermark(2001))

	chunkAsync3, err := chunker.Next()
	require.NoError(t, err)
	require.Equal(t, "`id` >= 4001 AND `id` < 5001", chunkAsync3.String())
	require.False(t, chunker.KeyBelowLowWatermark(2001))

	chunker.Feedback(chunkAsync2, time.Second, 1)
	watermark, err = chunker.GetLowWatermark()
	require.NoError(t, err)
	require.JSONEq(t, "{\"Key\":[\"id\"],\"ChunkSize\":1000,\"LowerBound\":{\"Value\": [\"1001\"],\"Inclusive\":true},\"UpperBound\":{\"Value\": [\"2001\"],\"Inclusive\":false}}", watermark)

	chunker.Feedback(chunkAsync3, time.Second, 1)
	watermark, err = chunker.GetLowWatermark()
	require.NoError(t, err)
	require.JSONEq(t, "{\"Key\":[\"id\"],\"ChunkSize\":1000,\"LowerBound\":{\"Value\": [\"1001\"],\"Inclusive\":true},\"UpperBound\":{\"Value\": [\"2001\"],\"Inclusive\":false}}", watermark)
	require.False(t, chunker.KeyBelowLowWatermark(2001))

	chunker.Feedback(chunkAsync1, time.Second, 1)
	watermark, err = chunker.GetLowWatermark()
	require.NoError(t, err)
	require.JSONEq(t, "{\"Key\":[\"id\"],\"ChunkSize\":1000,\"LowerBound\":{\"Value\": [\"4001\"],\"Inclusive\":true},\"UpperBound\":{\"Value\": [\"5001\"],\"Inclusive\":false}}", watermark)
	require.True(t, chunker.KeyBelowLowWatermark(2001))
	require.True(t, chunker.KeyBelowLowWatermark(5000))

	chunk, err = chunker.Next()
	require.NoError(t, err)
	require.Equal(t, "`id` >= 5001 AND `id` < 6001", chunk.String()) // should bump immediately
	watermark, err = chunker.GetLowWatermark()
	require.NoError(t, err)
	require.JSONEq(t, "{\"Key\":[\"id\"],\"ChunkSize\":1000,\"LowerBound\":{\"Value\": [\"4001\"],\"Inclusive\":true},\"UpperBound\":{\"Value\": [\"5001\"],\"Inclusive\":false}}", watermark)

	chunker.Feedback(chunk, time.Second, 1)
	watermark, err = chunker.GetLowWatermark()
	require.NoError(t, err)
	require.JSONEq(t, "{\"Key\":[\"id\"],\"ChunkSize\":1000,\"LowerBound\":{\"Value\": [\"5001\"],\"Inclusive\":true},\"UpperBound\":{\"Value\": [\"6001\"],\"Inclusive\":false}}", watermark)

	// Test that we have applied all stored chunks and the map is empty,
	// as we gave Feedback for all chunks.
	require.Empty(t, chunker.lowerBoundWatermarkMap)
}

// TestOptimisticChunkerKeyBelowLowWatermarkInflightFinalChunk is a regression
// test: KeyBelowLowWatermark used to return true for ALL keys as soon as the
// final chunk had been dispatched via Next(), even though earlier chunks could
// still be in flight (dispatched but not yet committed and fed back). With the
// buffered copier, dispatch and commit are decoupled, so a binlog DELETE for a
// key inside an in-flight chunk could flush to the target as a no-op before
// the chunk's INSERT landed, resurrecting a stale copy of the row. The
// shortcut must only fire once every dispatched chunk has been returned via
// Feedback().
func TestOptimisticChunkerKeyBelowLowWatermarkInflightFinalChunk(t *testing.T) {
	t1 := newTableInfo4Test("test", "t1")
	t1.minValue = Datum{Val: int64(1), Tp: signedType}
	t1.maxValue = Datum{Val: int64(4000), Tp: signedType}
	t1.EstimatedRows = 4000
	t1.KeyColumns = []string{"id"}
	t1.keyColumnsMySQLTp = []string{"bigint"}
	t1.keyDatums = []datumTp{signedType}
	t1.KeyIsAutoInc = true
	t1.Columns = []string{"id", "name"}
	// Prevent Next() from synchronously refreshing statistics (which needs a
	// real DB connection) when it reaches the end of the table.
	t1.statisticsLastUpdated = time.Now()

	chunker := &chunkerOptimistic{
		Ti:                t1,
		dynamicChunkSizer: dynamicChunkSizer{ChunkerTarget: ChunkerDefaultTarget},
		watermarkTracker:  watermarkTracker{lowerBoundWatermarkMap: make(map[string]*Chunk)},
		logger:            slog.Default(),
	}
	chunker.SetDynamicChunking(false)
	require.NoError(t, chunker.Open())

	// Dispatch every chunk up front, simulating parallel read workers that
	// race ahead of the async write workers.
	chunk0, err := chunker.Next() // `id` < 1
	require.NoError(t, err)
	chunk1, err := chunker.Next() // [1, 1001)
	require.NoError(t, err)
	chunk2, err := chunker.Next() // [1001, 2001)
	require.NoError(t, err)
	chunk3, err := chunker.Next() // [2001, 3001) — held in flight below
	require.NoError(t, err)
	require.Equal(t, "`id` >= 2001 AND `id` < 3001", chunk3.String())
	chunk4, err := chunker.Next() // [3001, 4001) — held in flight below
	require.NoError(t, err)
	finalChunk, err := chunker.Next() // `id` >= 4001 (final, open-ended)
	require.NoError(t, err)
	require.Nil(t, finalChunk.UpperBound)
	require.True(t, chunker.IsRead()) // the final chunk has been dispatched

	// Commit chunk0..chunk2: the contiguous low watermark advances to 2001.
	chunker.Feedback(chunk0, time.Second, 1)
	chunker.Feedback(chunk1, time.Second, 1000)
	chunker.Feedback(chunk2, time.Second, 1000)

	// The final chunk has been dispatched, but chunk3, chunk4 and the final
	// chunk itself are still in flight. Keys inside the in-flight ranges
	// must NOT be reported below the low watermark — the old shortcut
	// returned true for them as soon as finalChunkSent was set.
	require.False(t, chunker.KeyBelowLowWatermark(2500), "key inside in-flight chunk3 must not be below the low watermark")
	require.False(t, chunker.KeyBelowLowWatermark(3500), "key inside in-flight chunk4 must not be below the low watermark")
	// Keys in the contiguously-committed range still flush normally.
	require.True(t, chunker.KeyBelowLowWatermark(1500))

	// Committing the final chunk doesn't change anything while chunk3 and
	// chunk4 remain in flight.
	chunker.Feedback(finalChunk, time.Second, 1)
	require.False(t, chunker.KeyBelowLowWatermark(2500))

	// Commit chunk4 out of order: chunk3 is still in flight.
	chunker.Feedback(chunk4, time.Second, 1000)
	require.False(t, chunker.KeyBelowLowWatermark(2500))

	// Commit chunk3: every dispatched chunk has now been fed back, so the
	// post-copy steady state applies — everything is below.
	chunker.Feedback(chunk3, time.Second, 1000)
	require.True(t, chunker.KeyBelowLowWatermark(2500))
	require.True(t, chunker.KeyBelowLowWatermark(3500))
	require.True(t, chunker.KeyBelowLowWatermark(999999))
}

func TestOptimisticDynamicChunking(t *testing.T) {
	t1 := newTableInfo4Test("test", "t1")
	t1.minValue = Datum{Val: int64(1), Tp: signedType}
	t1.maxValue = Datum{Val: int64(1000000), Tp: signedType}
	t1.EstimatedRows = 1000000
	t1.KeyColumns = []string{"id"}
	t1.keyColumnsMySQLTp = []string{"bigint"}
	t1.keyDatums = []datumTp{signedType}
	t1.KeyIsAutoInc = true
	t1.Columns = []string{"id", "name"}
	t1.columnsMySQLTps = make(map[string]string)
	t1.columnsMySQLTps["id"] = "bigint"

	chunker, err := NewChunker(t1, ChunkerConfig{TargetChunkTime: 100 * time.Millisecond})
	require.NoError(t, err)

	require.NoError(t, chunker.Open())

	chunk, err := chunker.Next()
	require.NoError(t, err)
	chunker.Feedback(chunk, time.Second, 1) // way too long.

	chunk, err = chunker.Next()
	require.NoError(t, err)
	require.Equal(t, uint64(100), chunk.ChunkSize) // immediate change from before
	chunker.Feedback(chunk, time.Second, 1)        // way too long again, it will reduce to 10

	newChunk, err := chunker.Next()
	require.NoError(t, err)
	require.Equal(t, uint64(10), newChunk.ChunkSize) // immediate change from before
	// Feedback is only taken if the chunk.ChunkSize matches the current size.
	// so lets give bad feedback and see no change.
	newChunk.ChunkSize = 1234
	chunker.Feedback(newChunk, 10*time.Second, 1) // way too long.

	chunk, err = chunker.Next()
	require.NoError(t, err)
	require.Equal(t, uint64(10), chunk.ChunkSize)   // no change
	chunker.Feedback(chunk, 50*time.Microsecond, 1) // must give feedback to advance watermark.

	// Feedback to increase the chunk size is more gradual.
	for range 10 { // no change
		chunk, err = chunker.Next()
		chunker.Feedback(chunk, 50*time.Microsecond, 1) // very short.
		require.NoError(t, err)
		require.Equal(t, uint64(10), chunk.ChunkSize) // no change.
	}
	// On the 11th piece of feedback *with this chunk size*
	// it finally changes. But no greater than 50% increase at a time.
	chunk, err = chunker.Next()
	require.NoError(t, err)
	require.Equal(t, uint64(15), chunk.ChunkSize)
	chunker.Feedback(chunk, 50*time.Microsecond, 1)

	// Advance the watermark a little bit.
	for range 20 {
		chunk, err = chunker.Next()
		require.NoError(t, err)
		chunker.Feedback(chunk, time.Millisecond, 1)
	}

	// Fetch the watermark.
	watermark, err := chunker.GetLowWatermark()
	require.NoError(t, err)

	require.JSONEq(t, "{\"Key\":[\"id\"],\"ChunkSize\":22,\"LowerBound\":{\"Value\": [\"584\"],\"Inclusive\":true},\"UpperBound\":{\"Value\": [\"606\"],\"Inclusive\":false}}", watermark)

	// Start everything over again as t2.
	t2 := newTableInfo4Test("test", "t1")
	t2.minValue = Datum{Val: int64(1), Tp: signedType}
	t2.maxValue = Datum{Val: int64(1000000), Tp: signedType}
	t2.EstimatedRows = 1000000
	t2.KeyColumns = []string{"id"}
	t2.keyColumnsMySQLTp = []string{"bigint"}
	t2.keyDatums = []datumTp{signedType}
	t2.KeyIsAutoInc = true
	t2.Columns = []string{"id", "name"}
	t2.columnsMySQLTps = make(map[string]string)
	t2.columnsMySQLTps["id"] = "bigint"

	chunker2, err := NewChunker(t2, ChunkerConfig{NewTable: t2, TargetChunkTime: 100})
	require.NoError(t, err)
	require.NoError(t, chunker2.OpenAtWatermark(watermark))

	// The pointer goes to the lowerbound.value.
	// It could equally go to the upperbound.value but then
	// we would have to worry about off-by-1 errors.
	chunk, err = chunker2.Next()
	require.NoError(t, err)
	require.Equal(t, "584", chunk.LowerBound.Value[0].String())
}

// TestOptimisticResumeProgressAccounting is a regression test for block/spirit#950:
// on resume, rowsCopied was seeded from the absolute chunk pointer rather than
// its distance from MinValue. For tables whose low keys have been purged
// (MIN(pk) far above 0) this inflated the reported progress percentage by
// MIN(pk)/MAX(pk) at the stop/restart boundary -- in production a jump from
// 2.31% to 53.21%. Progress must be continuous across a resume.
func TestOptimisticResumeProgressAccounting(t *testing.T) {
	// Mimic a production table: minimum id ~682M (old rows purged), with an
	// auto_increment max of ~1341M.
	t1 := newTableInfo4Test("test", "events")
	t1.minValue = Datum{Val: int64(682769913), Tp: signedType}
	t1.maxValue = Datum{Val: int64(1341021280), Tp: signedType}
	t1.EstimatedRows = 1341021280
	t1.KeyColumns = []string{"id"}
	t1.keyColumnsMySQLTp = []string{"bigint"}
	t1.keyDatums = []datumTp{signedType}
	t1.KeyIsAutoInc = true
	t1.Columns = []string{"id", "name"}
	t1.columnsMySQLTps = make(map[string]string)
	t1.columnsMySQLTps["id"] = "bigint"

	chunker, err := NewChunker(t1, ChunkerConfig{NewTable: t1, TargetChunkTime: 100 * time.Millisecond})
	require.NoError(t, err)

	// Resume from the real production watermark (LowerBound id=713192535).
	watermark := `{"Key":["id"],"ChunkSize":639,"LowerBound":{"Value": ["713192535"],"Inclusive":true},"UpperBound":{"Value": ["713193174"],"Inclusive":false}}`
	require.NoError(t, chunker.OpenAtWatermark(watermark))

	rowsCopied, _, total := chunker.Progress()
	// rowsCopied is measured relative to MinValue, matching how a fresh copy
	// accumulates it -- NOT the absolute resume key (713192535, which produced
	// the bogus ~53% before the fix).
	require.Equal(t, uint64(713192535-682769913), rowsCopied)
	require.Equal(t, uint64(1341021280), total)

	// The reported percentage should be a few percent, nowhere near the ~53%
	// the bug produced.
	pct := float64(rowsCopied) / float64(total) * 100
	require.Less(t, pct, 10.0)
}

func TestOptimisticPrefetchChunking(t *testing.T) {
	db, err := sql.Open("mysql", testutils.DSN())
	require.NoError(t, err)
	defer func() {
		if err := db.Close(); err != nil {
			t.Logf("failed to close db: %v", err)
		}
	}()

	testutils.RunSQL(t, `DROP TABLE IF EXISTS tprefetch`)
	table := `CREATE TABLE tprefetch (
		id BIGINT NOT NULL AUTO_INCREMENT,
		created_at DATETIME(3) NULL,
		PRIMARY KEY (id)
	)`
	testutils.RunSQL(t, table)

	// insert about 11K rows.
	testutils.RunSQL(t, `INSERT INTO tprefetch (created_at) VALUES (NULL)`)
	testutils.RunSQL(t, `INSERT INTO tprefetch (created_at) SELECT NULL FROM tprefetch a JOIN tprefetch b JOIN tprefetch c`)
	testutils.RunSQL(t, `INSERT INTO tprefetch (created_at) SELECT NULL FROM tprefetch a JOIN tprefetch b JOIN tprefetch c`)
	testutils.RunSQL(t, `INSERT INTO tprefetch (created_at) SELECT NULL FROM tprefetch a JOIN tprefetch b JOIN tprefetch c`)
	testutils.RunSQL(t, `INSERT INTO tprefetch (created_at) SELECT NULL FROM tprefetch a JOIN tprefetch b LIMIT 10000`)

	// the max id should be able 11040
	// lets insert one far off ID: 300B
	// and then continue inserting at greater than the max dynamic chunk size.
	testutils.RunSQL(t, `INSERT INTO tprefetch (id, created_at) VALUES (300000000000, NULL)`)
	testutils.RunSQL(t, `INSERT INTO tprefetch (created_at) SELECT NULL FROM tprefetch a JOIN tprefetch b LIMIT 300000`)

	// and then another big gap
	// and then continue inserting at greater than the max dynamic chunk size.
	testutils.RunSQL(t, `INSERT INTO tprefetch (id, created_at) VALUES (600000000000, NULL)`)
	testutils.RunSQL(t, `INSERT INTO tprefetch (created_at) SELECT NULL FROM tprefetch a JOIN tprefetch b LIMIT 300000`)
	// and then one final value which is way out there.
	testutils.RunSQL(t, `INSERT INTO tprefetch (id, created_at) VALUES (900000000000, NULL)`)

	t1 := newTableInfo4Test("test", "tprefetch")
	t1.db = db
	require.NoError(t, t1.SetInfo(t.Context()))
	chunker := &chunkerOptimistic{
		Ti:                t1,
		dynamicChunkSizer: dynamicChunkSizer{ChunkerTarget: time.Second},
		logger:            slog.Default(),
	}
	chunker.SetDynamicChunking(true)
	require.NoError(t, chunker.Open())
	require.False(t, chunker.chunkPrefetchingEnabled)

	for !chunker.finalChunkSent {
		chunk, err := chunker.Next()
		require.NoError(t, err)
		chunker.Feedback(chunk, 100*time.Millisecond, 1) // way too short.
	}
	require.True(t, chunker.chunkPrefetchingEnabled)
}

func TestOptimisticChunkerReset(t *testing.T) {
	// Create a table info for testing
	t1 := &TableInfo{
		minValue:          Datum{Val: int64(1), Tp: signedType},
		maxValue:          Datum{Val: int64(1000000), Tp: signedType},
		EstimatedRows:     1000000,
		SchemaName:        "test",
		TableName:         "t1",
		QuotedTableName:   "`t1`",
		KeyColumns:        []string{"id"},
		keyColumnsMySQLTp: []string{"bigint"},
		keyDatums:         []datumTp{signedType},
		KeyIsAutoInc:      true,
		Columns:           []string{"id", "name"},
	}
	t1.statisticsLastUpdated = time.Now()

	// Create chunker
	chunker := &chunkerOptimistic{
		Ti:                t1,
		dynamicChunkSizer: dynamicChunkSizer{ChunkerTarget: ChunkerDefaultTarget},
		watermarkTracker:  watermarkTracker{lowerBoundWatermarkMap: make(map[string]*Chunk)},
		logger:            slog.Default(),
	}
	chunker.SetDynamicChunking(false)

	// Test that Reset() fails when chunker is not open
	err := chunker.Reset()
	require.Error(t, err)
	require.ErrorIs(t, err, ErrChunkerNotOpen)

	// Open the chunker
	require.NoError(t, chunker.Open())

	// Capture initial state after opening
	initialChunkPtr := chunker.chunkPtr
	initialChunkSize := chunker.chunkSize
	initialFinalChunkSent := chunker.finalChunkSent
	initialRowsCopied, initialChunksCopied, _ := chunker.Progress()

	// Process some chunks to change the state
	chunk1, err := chunker.Next()
	require.NoError(t, err)
	require.Equal(t, "`id` < 1", chunk1.String()) // first chunk

	chunk2, err := chunker.Next()
	require.NoError(t, err)
	require.Equal(t, "`id` >= 1 AND `id` < 1001", chunk2.String())

	chunk3, err := chunker.Next()
	require.NoError(t, err)
	require.Equal(t, "`id` >= 1001 AND `id` < 2001", chunk3.String())

	// Give feedback to advance watermark and change state
	chunker.Feedback(chunk1, time.Second, 100)
	chunker.Feedback(chunk2, time.Second, 100)
	chunker.Feedback(chunk3, time.Second, 100)

	// Verify state has changed
	currentRowsCopied, currentChunksCopied, _ := chunker.Progress()
	require.Greater(t, currentRowsCopied, initialRowsCopied)
	require.Greater(t, currentChunksCopied, initialChunksCopied)
	require.NotEqual(t, initialChunkPtr.String(), chunker.chunkPtr.String())

	// Verify watermark exists
	watermark, err := chunker.GetLowWatermark()
	require.NoError(t, err)
	require.NotEmpty(t, watermark)

	// Now reset the chunker
	err = chunker.Reset()
	require.NoError(t, err)

	// Verify state is reset to initial values
	require.Equal(t, initialChunkPtr.String(), chunker.chunkPtr.String(), "chunkPtr should be reset to initial value")
	require.Equal(t, initialChunkSize, chunker.chunkSize, "chunkSize should be reset to initial value")
	require.Equal(t, initialFinalChunkSent, chunker.finalChunkSent, "finalChunkSent should be reset to initial value")

	// Verify progress is reset
	resetRowsCopied, resetChunksCopied, _ := chunker.Progress()
	require.Equal(t, initialRowsCopied, resetRowsCopied, "rowsCopied should be reset to initial value")
	require.Equal(t, initialChunksCopied, resetChunksCopied, "chunksCopied should be reset to initial value")

	// Verify watermark is cleared
	require.Nil(t, chunker.watermark, "watermark should be nil after reset")
	require.Empty(t, chunker.lowerBoundWatermarkMap, "lowerBoundWatermarkMap should be empty after reset")
	require.Empty(t, chunker.chunkTimingInfo, "chunkTimingInfo should be empty after reset")
	require.False(t, chunker.chunkPrefetchingEnabled, "chunkPrefetchingEnabled should be false after reset")

	// Verify watermark is not ready after reset
	_, err = chunker.GetLowWatermark()
	require.Error(t, err)
	require.ErrorIs(t, err, ErrWatermarkNotReady)

	// Verify that after reset, the chunker produces the same sequence as a fresh chunker
	resetChunk1, err := chunker.Next()
	require.NoError(t, err)
	require.Equal(t, chunk1.String(), resetChunk1.String(), "First chunk after reset should match original first chunk")

	resetChunk2, err := chunker.Next()
	require.NoError(t, err)
	require.Equal(t, chunk2.String(), resetChunk2.String(), "Second chunk after reset should match original second chunk")

	// Verify KeyAboveHighWatermark behavior is reset
	// In the previous copy we had Next()'ed up to id=2000
	// Here we have only up to 1001.
	require.True(t, chunker.KeyAboveHighWatermark(1500), "KeyAboveHighWatermark not reset correctly")
	require.False(t, chunker.KeyAboveHighWatermark(900), "KeyAboveHighWatermark not reset correctly")

	resetChunk3, err := chunker.Next()
	require.NoError(t, err)
	require.Equal(t, chunk3.String(), resetChunk3.String(), "Third chunk after reset should match original third chunk")

	// Test that reset works even with more complex state changes
	chunker.Feedback(resetChunk1, 5*time.Second, 50) // Very slow feedback to trigger panic reduction

	// The chunk size should change due to panic factor
	_, err = chunker.Next()
	require.NoError(t, err)
	// The chunk size might be reduced due to the slow feedback

	// Reset again
	err = chunker.Reset()
	require.NoError(t, err)

	// Verify chunk size is back to initial value
	require.Equal(t, initialChunkSize, chunker.chunkSize, "chunkSize should be reset to initial value even after dynamic changes")

	// Verify we can still get the same first chunk
	finalResetChunk, err := chunker.Next()
	require.NoError(t, err)
	require.Equal(t, chunk1.String(), finalResetChunk.String(), "First chunk after second reset should still match original")
}

// TestOptimisticChunkerPrefetchReservedWord is a regression test for
// issue #828 covering the optimistic chunker's prefetch path. Before the
// fix, nextChunkByPrefetching emitted bare column names in SELECT and ORDER
// BY, which fails when the auto-inc PK column has a reserved-word name.
func TestOptimisticChunkerPrefetchReservedWord(t *testing.T) {
	testutils.RunSQL(t, "DROP TABLE IF EXISTS reserved_word_optimistic_t1")
	testutils.RunSQL(t, "CREATE TABLE reserved_word_optimistic_t1 ("+
		"`key` BIGINT NOT NULL AUTO_INCREMENT, "+
		"v VARCHAR(64) NOT NULL, "+
		"PRIMARY KEY (`key`)"+
		") ENGINE=InnoDB")
	testutils.RunSQL(t, "INSERT INTO reserved_word_optimistic_t1 (v) VALUES ('a'),('b'),('c'),('d'),('e')")

	db, err := sql.Open("mysql", testutils.DSN())
	require.NoError(t, err)
	defer utils.CloseAndLog(db)

	t1 := NewTableInfo(db, "test", "reserved_word_optimistic_t1")
	require.NoError(t, t1.SetInfo(t.Context()))
	require.Equal(t, []string{"key"}, t1.KeyColumns)
	require.True(t, t1.KeyIsAutoInc)

	chunker, err := NewChunker(t1, ChunkerConfig{})
	require.NoError(t, err)
	opt, ok := chunker.(*chunkerOptimistic)
	require.True(t, ok, "expected optimistic chunker for auto-inc single-column PK")
	require.NoError(t, opt.Open())

	// Force the prefetch path. nextChunkByPrefetching is what builds the
	// query that previously broke with reserved-word PK column names.
	opt.chunkPrefetchingEnabled = true
	opt.chunkPtr = Datum{Val: int64(0), Tp: signedType}

	_, err = opt.nextChunkByPrefetching()
	require.NoError(t, err, "prefetch query must succeed when PK column is a reserved word")

	require.NoError(t, opt.Close())
}

// TestOptimisticChunkerReservedWordTableName covers issue #828 from the
// table-name angle. Even though TableInfo backtick-wraps QuotedTableName
// at construction, this test guards against any future regression where a
// SQL builder forgets to use QuotedTableName.
func TestOptimisticChunkerReservedWordTableName(t *testing.T) {
	testutils.RunSQL(t, "DROP TABLE IF EXISTS `order`")
	testutils.RunSQL(t, "CREATE TABLE `order` ("+
		"id BIGINT NOT NULL AUTO_INCREMENT, "+
		"v VARCHAR(64) NOT NULL, "+
		"PRIMARY KEY (id)"+
		") ENGINE=InnoDB")
	testutils.RunSQL(t, "INSERT INTO `order` (v) VALUES ('a'),('b'),('c'),('d'),('e')")
	t.Cleanup(func() { testutils.RunSQL(t, "DROP TABLE IF EXISTS `order`") })

	db, err := sql.Open("mysql", testutils.DSN())
	require.NoError(t, err)
	defer utils.CloseAndLog(db)

	t1 := NewTableInfo(db, "test", "order")
	require.NoError(t, t1.SetInfo(t.Context()))
	require.Equal(t, "`order`", t1.QuotedTableName)
	require.True(t, t1.KeyIsAutoInc)

	chunker, err := NewChunker(t1, ChunkerConfig{})
	require.NoError(t, err)
	opt, ok := chunker.(*chunkerOptimistic)
	require.True(t, ok)
	require.NoError(t, opt.Open())

	// Walk the chunker — this exercises Next() on the standard path.
	for {
		_, err := opt.Next()
		if err != nil {
			require.ErrorIs(t, err, ErrTableIsRead)
			break
		}
	}

	// Also exercise the prefetch path explicitly.
	opt.chunkPrefetchingEnabled = true
	opt.chunkPtr = Datum{Val: int64(0), Tp: signedType}
	opt.finalChunkSent = false
	_, err = opt.nextChunkByPrefetching()
	require.NoError(t, err)

	require.NoError(t, opt.Close())
}

// KeyAboveDispatchedChunks is KeyAboveHighWatermark without the resume guard:
// on a resume, keys up to the new table's max are guarded, because their rows
// may already be there.
func TestOptimisticKeyAboveDispatchedChunks(t *testing.T) {
	t1 := newTableInfo4Test("test", "events")
	t1.minValue = Datum{Val: int64(1), Tp: signedType}
	t1.maxValue = Datum{Val: int64(10000), Tp: signedType}
	t1.EstimatedRows = 10000
	t1.KeyColumns = []string{"id"}
	t1.keyColumnsMySQLTp = []string{"bigint"}
	t1.keyDatums = []datumTp{signedType}
	t1.KeyIsAutoInc = true
	t1.Columns = []string{"id", "name"}
	t1.columnsMySQLTps = map[string]string{"id": "bigint"}

	chunker, err := NewChunker(t1, ChunkerConfig{NewTable: t1, TargetChunkTime: 100 * time.Millisecond})
	require.NoError(t, err)
	opt := chunker.(*chunkerOptimistic)
	require.False(t, opt.KeyAboveDispatchedChunks([]any{int64(5000)}), "nothing dispatched")

	watermark := `{"Key":["id"],"ChunkSize":100,"LowerBound":{"Value": ["100"],"Inclusive":true},"UpperBound":{"Value": ["200"],"Inclusive":false}}`
	require.NoError(t, chunker.OpenAtWatermark(watermark))
	require.False(t, opt.KeyAboveHighWatermark(int64(5000)), "the guard: the row may be in the new table")
	require.True(t, opt.KeyAboveDispatchedChunks([]any{int64(5000)}))
	require.True(t, opt.KeyAboveDispatchedChunks([]any{int64(100)}), "the chunk pointer is the first key not dispatched")
	require.False(t, opt.KeyAboveDispatchedChunks([]any{int64(99)}))

	opt.finalChunkSent = true
	require.False(t, opt.KeyAboveDispatchedChunks([]any{int64(5000)}), "once the final chunk is dispatched nothing is above")
}
