package pgerr_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/pkgs/pgerr"
)

var errBoom = errors.New("boom")

func TestCode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err         error
		name        string
		wantCode    string
		wantReplied bool
	}{
		{name: "an answer", err: &pgconn.PgError{Code: "42P01"}, wantCode: "42P01", wantReplied: true},
		{
			name:        "wrapped",
			err:         fmt.Errorf("read: %w", &pgconn.PgError{Code: "42501"}),
			wantCode:    "42501",
			wantReplied: true,
		},
		{name: "another error", err: errBoom},
		{name: "no error"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			code, replied := pgerr.Code(tt.err)

			assert.Equal(t, tt.wantCode, code)
			assert.Equal(t, tt.wantReplied, replied)
		})
	}
}
