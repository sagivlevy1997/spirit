package check

import (
	"context"
	"errors"
	"log/slog"

	"github.com/pingcap/tidb/pkg/parser/ast"
	_ "github.com/pingcap/tidb/pkg/parser/test_driver"
)

func init() {
	registerCheck("primarykey", primaryKeyCheck, ScopePreflight)
}

// primaryKeyCheck refuses the primary key changes no migration can run:
// a key dropped and not added back, and a new key on a prefix or an
// expression, which cannot identify a row by its columns.
//
// Any other change to the key passes here and is decided once the new table
// exists. A key added back on the same columns (only ASC/DESC changed) runs
// as it always has, on the primary key. A key on other columns runs on a key
// the old and new tables share -- the same NOT NULL columns, unique in both
// -- and a statement that leaves no such key fails at setup, before anything
// is copied (migration.resolveSharedKey). That decision needs the new
// table's actual keys, which only the server's ALTER of it can tell: a
// DROP COLUMN narrows every key it takes a column from, and the statement
// alone does not say so.
func primaryKeyCheck(ctx context.Context, r Resources, logger *slog.Logger) error {
	alterStmt, ok := (*r.Statement.StmtNode).(*ast.AlterTableStmt)
	if !ok {
		return errors.New("not a valid alter table statement")
	}
	var dropsPK bool
	var addedPK *ast.Constraint
	for _, spec := range alterStmt.Specs {
		if spec.Tp == ast.AlterTableDropPrimaryKey {
			dropsPK = true
		}
		if spec.Tp == ast.AlterTableAddConstraint && spec.Constraint.Tp == ast.ConstraintPrimaryKey {
			addedPK = spec.Constraint
		}
	}
	if !dropsPK {
		return nil // no problems
	}
	if addedPK == nil {
		return errors.New("dropping primary key is not supported, except to add one back in the same statement")
	}
	for _, part := range addedPK.Keys {
		if part.Column == nil || part.Expr != nil || part.Length > 0 {
			return errors.New("dropping primary key is not supported, except to add one back on whole columns (no prefix length or expression)")
		}
	}
	return nil
}
