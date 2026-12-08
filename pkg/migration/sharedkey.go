package migration

import (
	"context"
	"fmt"
	"strings"

	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/table"
)

// resolveSharedKeys picks the key each change copies, applies and checksums
// on. It runs once both tables exist -- after the new table is created and
// altered on a fresh start, after it is read back on a resume -- and before
// any chunker is built, so the copy, the binlog applier and the checksum all
// see the same key from the first row.
func (r *Runner) resolveSharedKeys(ctx context.Context) error {
	for _, change := range r.changes {
		if err := change.resolveSharedKey(ctx); err != nil {
			return err
		}
	}
	return nil
}

// resolveSharedKey leaves a change on the PRIMARY KEY unless its ALTER
// changed which columns the primary key is on. That is every migration
// that does not touch the key, and every one that only flips a column's
// ASC/DESC: for them nothing here changes anything.
//
// When the columns do change, the old key cannot be the migration's key --
// its columns may be gone from the new table, so the applier's
// DELETE ... WHERE (pk) IN and the checksum's ranges would name a missing
// column -- and neither can the new one, whose columns are not known to be
// unique in the old table, so INSERT IGNORE would drop the rows that
// collide on it without an error. What works is gh-ost's shared key: the
// same NOT NULL columns, in the same order, unique in BOTH tables. Every
// row in the old table has exactly one row in the new one with the same
// values there, so the copy can range over it, the applier can find a row
// by it, and the checksum can compare chunks of it.
//
// It reads both tables from information_schema rather than predicting the
// new one from the statement: the server already applied the ALTER to the
// new table, so what it reports is the key the copy will actually meet,
// including a key MySQL narrowed implicitly because a DROP COLUMN took one
// of its columns.
func (c *tableChange) resolveSharedKey(ctx context.Context) error {
	db := c.runner.db
	oldKeys, err := table.UniqueKeys(ctx, db, c.table.TableName)
	if err != nil {
		return err
	}
	newKeys, err := table.UniqueKeys(ctx, db, c.newTable.TableName)
	if err != nil {
		return err
	}
	oldPK, newPK := primaryOf(oldKeys), primaryOf(newKeys)
	if oldPK == nil {
		return fmt.Errorf("table %s has no primary key", c.table.TableName)
	}
	if newPK == nil {
		return fmt.Errorf("the ALTER leaves %s without a primary key; spirit needs one on the new table", c.table.TableName)
	}
	if oldPK.SameColumns(*newPK) {
		return nil // the key is untouched (or changed direction only)
	}
	oldKey, newKey, ok := sharedKey(oldKeys, newKeys)
	if !ok {
		return fmt.Errorf("the ALTER changes the primary key of %s from (%s) to (%s), and no unique key on the same NOT NULL columns exists in both the old and the new table, so a row in one cannot be matched to its row in the other. "+
			"Add UNIQUE KEY (%s) in an earlier migration, or keep a UNIQUE KEY on (%s) in this one",
			c.table.TableName, strings.Join(oldPK.Columns, ", "), strings.Join(newPK.Columns, ", "),
			strings.Join(newPK.Columns, ", "), strings.Join(oldPK.Columns, ", "))
	}
	if err := c.table.UseKey(ctx, oldKey.Name); err != nil {
		return err
	}
	if err := c.newTable.UseKey(ctx, newKey.Name); err != nil {
		return err
	}
	c.runner.logger.Info("the ALTER changes the primary key; copying on a key both tables share",
		"table", c.table.TableName,
		"old-primary-key", strings.Join(oldPK.Columns, ","),
		"new-primary-key", strings.Join(newPK.Columns, ","),
		"shared-key", strings.Join(oldKey.Columns, ","),
		"old-table-index", oldKey.Name,
		"new-table-index", newKey.Name,
	)
	return nil
}

func primaryOf(keys []table.UniqueKey) *table.UniqueKey {
	for i := range keys {
		if keys[i].IsPrimary() {
			return &keys[i]
		}
	}
	return nil
}

// sharedKey finds a pair of usable unique keys, one per table, on the same
// columns. In order of preference:
//
//  1. the old PRIMARY KEY, kept unique in the new table -- the copy reads
//     the old table's clustered index in order, as it does for any
//     migration;
//  2. the new PRIMARY KEY, already unique in the old table -- the applier
//     and the checksum find rows in the new table by its clustered index;
//  3. any other pair.
//
// UniqueKeys orders each list PRIMARY first and then by name, so the choice
// is the same every time it is made against the same two tables, which is
// what lets a resume land on the key its checkpoint was written in.
func sharedKey(oldKeys, newKeys []table.UniqueKey) (table.UniqueKey, table.UniqueKey, bool) {
	match := func(oldOK, newOK func(table.UniqueKey) bool) (table.UniqueKey, table.UniqueKey, bool) {
		for _, o := range oldKeys {
			if !o.Usable() || !oldOK(o) {
				continue
			}
			for _, n := range newKeys {
				if n.Usable() && newOK(n) && o.SameColumns(n) {
					return o, n, true
				}
			}
		}
		return table.UniqueKey{}, table.UniqueKey{}, false
	}
	primary := func(k table.UniqueKey) bool { return k.IsPrimary() }
	anyKey := func(table.UniqueKey) bool { return true }
	if o, n, ok := match(primary, anyKey); ok {
		return o, n, true
	}
	if o, n, ok := match(anyKey, primary); ok {
		return o, n, true
	}
	return match(anyKey, anyKey)
}

// dropNewTables removes the new tables a fresh start created, for a failure
// found before anything was copied into them. Left behind, they are
// leftovers the next attempt has to be told it may take over.
func (r *Runner) dropNewTables(ctx context.Context) {
	for _, change := range r.changes {
		if change.newTable == nil {
			continue
		}
		if err := dbconn.Exec(ctx, r.db, "DROP TABLE IF EXISTS %n", change.newTable.TableName); err != nil {
			r.logger.Error("could not drop the new table after a failed setup", "table", change.newTable.TableName, "error", err)
		}
	}
}
