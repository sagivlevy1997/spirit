package utils

const (
	suffixCheckpoint = "_chkpnt"
	suffixNew        = "_new"
	suffixOld        = "_old"
	suffixKept       = "_del"
)

// AuxTableName builds a deterministic auxiliary table name for the given
// original table name and suffix (e.g. "_chkpnt", "_new", "_old"). The
// returned name is `_<table><suffix>`, with the table-name portion
// deterministically truncated when needed and the result hard-capped at
// MySQL's 64-character identifier limit (a defensive guard against an
// abusively long suffix; in practice callers pass small suffixes).
//
// Truncation is deterministic: the same (tableName, suffix) input always
// produces the same output. Two distinct table names that share a long
// common prefix can collide; callers must record the original table name
// out-of-band (e.g. in the checkpoint) so collisions can be detected.
func AuxTableName(tableName, suffix string) string {
	truncated := TruncateTableName(tableName, 1+len(suffix))
	result := "_" + truncated + suffix
	if len(result) > MaxTableNameLength {
		result = result[:MaxTableNameLength]
	}
	return result
}

// CheckpointTableName returns the auxiliary checkpoint table name for the
// given original table.
func CheckpointTableName(tableName string) string {
	return AuxTableName(tableName, suffixCheckpoint)
}

// NewTableName returns the auxiliary _new table name for the given original
// table.
func NewTableName(tableName string) string {
	return AuxTableName(tableName, suffixNew)
}

// OldTableName returns the auxiliary _old table name for the given original
// table.
func OldTableName(tableName string) string {
	return AuxTableName(tableName, suffixOld)
}

// KeptTableName returns the _del table name the original table is renamed to
// when SkipDropAfterCutover is set. It is the name gh-ost leaves behind. The
// name is the same for every migration of a table, and the table it names holds
// the only copy of the pre-migration data, so spirit never drops it: a
// migration refuses to run while one exists (see check.keptTableCheck).
func KeptTableName(tableName string) string {
	return AuxTableName(tableName, suffixKept)
}
