package migration

import (
	"testing"

	"github.com/alecthomas/kong"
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
		"a Migration built in Go must start at 0, the original rule")
}

// The command line is how the app runs spirit, so the default it gets is the
// tag's, parsed the way cmd/spirit parses it.
func TestChecksumMaxConfirmedRepairsDefaultsToTenOnTheCommandLine(t *testing.T) {
	t.Parallel()
	parse := func(args ...string) int {
		var cli struct {
			Migrate Migration `cmd:""`
		}
		parser, err := kong.New(&cli)
		require.NoError(t, err)
		_, err = parser.Parse(append([]string{"migrate", "--table", "t1", "--alter", "ENGINE=INNODB"}, args...))
		require.NoError(t, err)
		return cli.Migrate.ChecksumMaxConfirmedRepairs
	}
	assert.Equal(t, 10, parse())
	assert.Equal(t, 0, parse("--checksum-max-confirmed-repairs=0"), "0 must still turn it off")
	assert.Equal(t, 3, parse("--checksum-max-confirmed-repairs=3"))
}

func TestChecksumMaxConfirmedRepairsMustNotBeNegative(t *testing.T) {
	t.Parallel()
	migration := &Migration{Table: "test_table", Alter: "ENGINE=INNODB", ChecksumMaxConfirmedRepairs: -1}
	_, err := migration.normalizeOptions()
	require.Error(t, err, "a negative cap was accepted at startup; NewChecker would only refuse it after the copy")
}
