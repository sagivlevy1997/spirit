package table

import (
	"context"
	"database/sql"
	"log/slog"
	"sort"
	"strings"
)

// UniqueKey is one unique index (the PRIMARY KEY included) as
// information_schema describes it.
type UniqueKey struct {
	Name    string
	Columns []string // in index order; a functional part reads as ""

	Nullable   bool // some column allows NULL, so NULLs may repeat
	Prefix     bool // some part indexes only a prefix (SUB_PART), so values may collide
	Expression bool // some part is an expression, not a column
	Invisible  bool // the optimizer will not use it to find a row
}

// Usable is true when the key identifies a row by its columns alone: two
// rows can never share its values, and a range over them is served by the
// index. That is what the copier, the applier and the checksum need from
// whatever key they run on.
func (k UniqueKey) Usable() bool {
	return !k.Nullable && !k.Prefix && !k.Expression && !k.Invisible
}

// SameColumns is true when both keys are on the same columns in the same
// order. Direction (ASC/DESC) does not count: a range in either direction is
// served by the index, and uniqueness does not depend on it.
func (k UniqueKey) SameColumns(other UniqueKey) bool {
	if len(k.Columns) != len(other.Columns) || len(k.Columns) == 0 {
		return false
	}
	for i := range k.Columns {
		if k.Columns[i] == "" || !strings.EqualFold(k.Columns[i], other.Columns[i]) {
			return false
		}
	}
	return true
}

// IsPrimary is true for the PRIMARY KEY.
func (k UniqueKey) IsPrimary() bool {
	return strings.EqualFold(k.Name, "PRIMARY")
}

// UniqueKeys lists the unique indexes on tableName in the connection's
// current database: the PRIMARY KEY first, the rest by name, so whoever
// picks among them picks the same one every time -- a resume must land on
// the key the checkpoint was written in.
func UniqueKeys(ctx context.Context, db *sql.DB, tableName string) ([]UniqueKey, error) {
	rows, err := db.QueryContext(ctx, `SELECT INDEX_NAME, COLUMN_NAME, SUB_PART, NULLABLE, IS_VISIBLE
		FROM information_schema.STATISTICS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND NON_UNIQUE = 0
		ORDER BY INDEX_NAME, SEQ_IN_INDEX`, tableName)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err := rows.Close(); err != nil {
			slog.Error("failed to close rows", "error", err)
		}
	}()
	byName := map[string]*UniqueKey{}
	var order []string
	for rows.Next() {
		var name, nullable, visible string
		var column sql.NullString
		var subPart sql.NullInt64
		if err := rows.Scan(&name, &column, &subPart, &nullable, &visible); err != nil {
			return nil, err
		}
		key, ok := byName[name]
		if !ok {
			key = &UniqueKey{Name: name}
			byName[name] = key
			order = append(order, name)
		}
		key.Columns = append(key.Columns, column.String)
		key.Expression = key.Expression || !column.Valid
		key.Prefix = key.Prefix || subPart.Valid
		key.Nullable = key.Nullable || strings.EqualFold(nullable, "YES")
		key.Invisible = key.Invisible || strings.EqualFold(visible, "NO")
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	keys := make([]UniqueKey, 0, len(order))
	for _, name := range order {
		keys = append(keys, *byName[name])
	}
	sort.SliceStable(keys, func(i, j int) bool {
		if keys[i].IsPrimary() != keys[j].IsPrimary() {
			return keys[i].IsPrimary()
		}
		return keys[i].Name < keys[j].Name
	})
	return keys, nil
}
