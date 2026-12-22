package mongoerr_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/topology"

	"github.com/blackbirdworks/semaphore/pkgs/mongoerr"
)

var errBoom = errors.New("boom")

func TestServerCodes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err         error
		name        string
		wantCodes   []int
		wantReplied bool
	}{
		{name: "a command error", err: mongo.CommandError{Code: 11000}, wantCodes: []int{11000}, wantReplied: true},
		{
			name: "wrapped", err: fmt.Errorf("write: %w", mongo.CommandError{Code: 13}),
			wantCodes: []int{13}, wantReplied: true,
		},
		{name: "another error", err: errBoom},
		{name: "no error"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			codes, replied := mongoerr.ServerCodes(tt.err)

			assert.Equal(t, tt.wantCodes, codes)
			assert.Equal(t, tt.wantReplied, replied)
		})
	}
}

func TestIsServerSelection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err  error
		name string
		want bool
	}{
		{name: "a selection error", err: topology.ServerSelectionError{}, want: true},
		{name: "wrapped", err: fmt.Errorf("ping: %w", topology.ServerSelectionError{}), want: true},
		{name: "another error", err: errBoom},
		{name: "no error"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, mongoerr.IsServerSelection(tt.err))
		})
	}
}
