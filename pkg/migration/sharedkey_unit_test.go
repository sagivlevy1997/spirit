package migration

import (
	"testing"

	"github.com/block/spirit/pkg/table"
	"github.com/stretchr/testify/require"
)

func key(name string, columns ...string) table.UniqueKey {
	return table.UniqueKey{Name: name, Columns: columns}
}

// TestSharedKeyPreference: the old primary key first (the copy keeps reading
// the clustered index), then the new primary key, then anything -- and the
// same answer every time for the same two tables.
func TestSharedKeyPreference(t *testing.T) {
	for _, tc := range []struct {
		name             string
		oldKeys, newKeys []table.UniqueKey
		wantOld, wantNew string
	}{
		{
			name:    "narrowed: the new primary key was made unique in the old table first",
			oldKeys: []table.UniqueKey{key("PRIMARY", "tenant_id", "entity_id"), key("entity_id_uq", "entity_id")},
			newKeys: []table.UniqueKey{key("PRIMARY", "entity_id")},
			wantOld: "entity_id_uq", wantNew: "PRIMARY",
		},
		{
			name:    "widened: the old primary key is kept unique in the new table",
			oldKeys: []table.UniqueKey{key("PRIMARY", "id")},
			newKeys: []table.UniqueKey{key("PRIMARY", "id", "version"), key("id_uq", "id")},
			wantOld: "PRIMARY", wantNew: "id_uq",
		},
		{
			name:    "both available: the old primary key wins",
			oldKeys: []table.UniqueKey{key("PRIMARY", "id"), key("uuid_uq", "uuid")},
			newKeys: []table.UniqueKey{key("PRIMARY", "uuid"), key("id_uq", "id")},
			wantOld: "PRIMARY", wantNew: "id_uq",
		},
		{
			name:    "neither primary key is shared: another pair, first by name",
			oldKeys: []table.UniqueKey{key("PRIMARY", "id"), key("b_uq", "b"), key("c_uq", "c")},
			newKeys: []table.UniqueKey{key("PRIMARY", "uuid"), key("c_uq", "c"), key("b_uq2", "b")},
			wantOld: "b_uq", wantNew: "b_uq2",
		},
		{
			name:    "column names are case-insensitive",
			oldKeys: []table.UniqueKey{key("PRIMARY", "a", "b"), key("u", "B")},
			newKeys: []table.UniqueKey{key("PRIMARY", "b")},
			wantOld: "u", wantNew: "PRIMARY",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, n, ok := sharedKey(tc.oldKeys, tc.newKeys)
			require.True(t, ok)
			require.Equal(t, tc.wantOld, o.Name)
			require.Equal(t, tc.wantNew, n.Name)
		})
	}
}

// TestSharedKeyRefusals: a pair is only a shared key if both halves can
// identify a row by the same columns, in the same order.
func TestSharedKeyRefusals(t *testing.T) {
	nullable := key("u", "entity_id")
	nullable.Nullable = true
	prefix := key("u", "entity_id")
	prefix.Prefix = true
	expression := key("u", "")
	expression.Expression = true
	invisible := key("u", "entity_id")
	invisible.Invisible = true
	for _, tc := range []struct {
		name             string
		oldKeys, newKeys []table.UniqueKey
	}{
		{"no unique key on the new key's columns", []table.UniqueKey{key("PRIMARY", "tenant_id", "entity_id")}, []table.UniqueKey{key("PRIMARY", "entity_id")}},
		{"reordered", []table.UniqueKey{key("PRIMARY", "a", "b")}, []table.UniqueKey{key("PRIMARY", "b", "a")}},
		{"a superset is not the same key", []table.UniqueKey{key("PRIMARY", "a"), key("u", "a", "b")}, []table.UniqueKey{key("PRIMARY", "b")}},
		{"nullable: NULLs repeat", []table.UniqueKey{key("PRIMARY", "id"), nullable}, []table.UniqueKey{key("PRIMARY", "entity_id")}},
		{"prefix: values collide", []table.UniqueKey{key("PRIMARY", "id"), prefix}, []table.UniqueKey{key("PRIMARY", "entity_id")}},
		{"expression", []table.UniqueKey{key("PRIMARY", "id"), expression}, []table.UniqueKey{key("PRIMARY", "")}},
		{"invisible: not used to find a row", []table.UniqueKey{key("PRIMARY", "id"), invisible}, []table.UniqueKey{key("PRIMARY", "entity_id")}},
		{"invisible on the new side", []table.UniqueKey{key("PRIMARY", "id")}, []table.UniqueKey{key("PRIMARY", "id", "v"), invisible}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, ok := sharedKey(tc.oldKeys, tc.newKeys)
			require.False(t, ok)
		})
	}
}
