package helper_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/alecthomas/kong"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
)

type groupCLI struct {
	Group struct {
		One struct{} `cmd:""`
		Two struct{} `cmd:""`
	} `cmd:""`
}

func TestIsMissingSubcommand(t *testing.T) {
	t.Parallel()

	parser, err := kong.New(&groupCLI{})
	require.NoError(t, err)

	_, missing := parser.Parse([]string{"group"})
	require.Error(t, missing)

	_, unknown := parser.Parse([]string{"group", "three"})
	require.Error(t, unknown)

	tests := []struct {
		err  error
		name string
		want bool
	}{
		{name: "kong refusal of a group without a subcommand", err: missing, want: true},
		{name: "the same refusal wrapped", err: fmt.Errorf("parse: %w", missing), want: true},
		{name: "another parse error", err: unknown, want: false},
		{name: "a plain error", err: errors.New("boom"), want: false},
		{name: "no error", err: nil, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, helper.IsMissingSubcommand(tt.err))
		})
	}
}
