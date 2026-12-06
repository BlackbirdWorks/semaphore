package flagcheck_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/dto"
)

// TestCaseOnlyKeysAreTwoFlags proves that flag keys differing only by letter case stay two distinct flags in TOML.
func TestCaseOnlyKeysAreTwoFlags(t *testing.T) {
	t.Parallel()

	body := []byte("[Flag.variations]\na = true\nb = false\n[Flag.defaultRule]\nvariation = \"a\"\n" +
		"[flag.variations]\na = true\nb = false\n[flag.defaultRule]\nvariation = \"a\"\n")

	flags, err := dto.ConvertToFlagStruct(body, "toml")
	require.NoError(t, err)
	require.Len(t, flags, 2)
	require.Contains(t, flags, "Flag")
	require.Contains(t, flags, "flag")
}
