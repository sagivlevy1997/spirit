package migration

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Both ends of --checksum-max-confirmed-repairs, without a database: the flag
// is refused at startup when negative, and its value reaches the initial
// checker's config. Either end dropped and the flag parses and does nothing.
func TestChecksumMaxConfirmedRepairsReachesTheChecker(t *testing.T) {
	t.Parallel()
	r := &Runner{migration: &Migration{ChecksumMaxConfirmedRepairs: 7}}
	assert.Equal(t, 7, r.initialCheckerConfig().MaxConfirmedRepairs)

	off := &Runner{migration: &Migration{}}
	assert.Zero(t, off.initialCheckerConfig().MaxConfirmedRepairs,
		"the default must stay 0, which keeps the full second pass")
}

func TestChecksumMaxConfirmedRepairsMustNotBeNegative(t *testing.T) {
	t.Parallel()
	migration := &Migration{Table: "test_table", Alter: "ENGINE=INNODB", ChecksumMaxConfirmedRepairs: -1}
	_, err := migration.normalizeOptions()
	require.Error(t, err, "a negative cap was accepted at startup; NewChecker would only refuse it after the copy")
}
