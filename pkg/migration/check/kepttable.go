package check

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/block/spirit/pkg/utils"
)

func init() {
	registerCheck("kepttable", keptTableCheck, ScopePreflight|ScopeCutover)
}

// keptTableCheck refuses a SkipDropAfterCutover migration while the _del table
// it would rename the original to already exists. That table is normally the
// original an earlier migration (or gh-ost) kept, so dropping it to make room is
// not ours to do. Preflight fails before any rows are copied; the cutover scope
// catches one created while the copy was running.
func keptTableCheck(ctx context.Context, r Resources, logger *slog.Logger) error {
	if !r.SkipDropAfterCutover {
		return nil
	}
	keptName := utils.KeptTableName(r.Table.TableName)
	var count int
	if err := r.DB.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
		r.Table.SchemaName, keptName,
	).Scan(&count); err != nil {
		return fmt.Errorf("could not check whether table '%s' exists: %w", keptName, err)
	}
	if count > 0 {
		return fmt.Errorf("table '%s' already exists: the original table is kept under that name after the cutover, and spirit does not drop it. Drop or rename it first", keptName)
	}
	return nil
}
