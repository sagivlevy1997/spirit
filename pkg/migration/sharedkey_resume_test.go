//go:build singleversion

package migration

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/block/spirit/pkg/testutils"
	"github.com/stretchr/testify/require"
)

// TestResumeSharedKey: the checkpoint's watermark is a position in the shared
// key, so a resume has to pick the same key again -- from tables that now
// include a half-copied _new -- or the copy restarts in the wrong place.
func TestResumeSharedKey(t *testing.T) {
	t.Parallel()
	const name = "sk_resume"
	tt := testutils.NewTestTable(t, name, fmt.Sprintf(articleTranslation, name))
	for batch := range 8 {
		var rows []string
		for i := batch * 2500; i < (batch+1)*2500; i++ {
			rows = append(rows, fmt.Sprintf("(%d, 'e-%06d', 'l%d', 'a-%06d', 'seed_%d')", i%37, i, i%5, i, i))
		}
		testutils.RunSQL(t, fmt.Sprintf("INSERT INTO %s VALUES %s", name, strings.Join(rows, ",")))
	}
	m1 := NewTestRunner(t, name, addSharedKey)
	require.NoError(t, m1.Run(t.Context()))
	require.NoError(t, m1.Close())

	m := NewTestRunner(t, name, narrowPrimaryKey,
		WithThreads(1),
		WithTargetChunkTime(100*time.Millisecond),
		WithTestThrottler())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c := make(chan error, 1)
	go func() {
		c <- m.Run(ctx)
	}()
	waitForCheckpoint(t, m)
	cancel()
	require.Error(t, <-c) // interrupted as soon as a checkpoint is saved
	require.NoError(t, m.Close())

	m2 := NewTestRunner(t, name, narrowPrimaryKey, WithThreads(2))
	logged := logTo(m2)
	require.NoError(t, m2.Run(t.Context()))
	require.True(t, m2.usedResumeFromCheckpoint)
	output := logged.String()
	require.NoError(t, m2.Close())
	require.Contains(t, output, "old-table-index=entity_id_uq")
	require.NotContains(t, output, "chunk verification failed")

	var count int
	require.NoError(t, tt.DB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM "+name).Scan(&count))
	require.Equal(t, 20000, count)
	var tbl, ddl string
	require.NoError(t, tt.DB.QueryRowContext(t.Context(), "SHOW CREATE TABLE "+name).Scan(&tbl, &ddl))
	require.Contains(t, ddl, "PRIMARY KEY (`entity_id`)")
	require.NotContains(t, ddl, "tenant_id")
}
