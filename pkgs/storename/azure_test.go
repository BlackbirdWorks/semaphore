package storename_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/pkgs/storename"
)

const emptyCase = "empty"

func TestValidAzureAccountName(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		value string
		want  bool
	}{
		{name: "single letter", value: "a", want: true},
		{name: "short account", value: "acct", want: true},
		{name: "alphanumeric and hyphen", value: "dev-account-1", want: true},
		{name: emptyCase, value: "", want: false},
		{name: "leading hyphen", value: "-acct", want: false},
		{name: "trailing hyphen", value: "acct-", want: false},
		{name: "dot host injection", value: "acct.evil.com", want: false},
		{name: "slash path injection", value: "acct/path", want: false},
		{name: "backslash", value: `acct\path`, want: false},
		{name: "query injection", value: "acct?sig=1", want: false},
		{name: "fragment injection", value: "acct#frag", want: false},
		{name: "port colon", value: "acct:80", want: false},
		{name: "userinfo at", value: "acct@evil", want: false},
		{name: "percent encoding", value: "acct%2fother", want: false},
		{name: "space", value: "wrong name", want: false},
		{name: "control char", value: "acct\n", want: false},
		{name: "reserved $root", value: "$root", want: false},
		{name: "reserved $web", value: "$web", want: false},
		{name: "reserved $logs", value: "$logs", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, storename.ValidAzureAccountName(tt.value))
		})
	}
}

func TestValidAzureContainer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		value string
		want  bool
	}{
		{name: "single letter", value: "c", want: true},
		{name: "short container", value: "c1", want: true},
		{name: "alphanumeric and hyphen", value: "flag-control-1", want: true},
		{name: "reserved $root", value: "$root", want: true},
		{name: "reserved $web", value: "$web", want: true},
		{name: "reserved $logs", value: "$logs", want: true},
		{name: emptyCase, value: "", want: false},
		{name: "leading hyphen", value: "-container", want: false},
		{name: "trailing hyphen", value: "container-", want: false},
		{name: "dot segment", value: "c.d", want: false},
		{name: "slash traversal", value: "c/../other", want: false},
		{name: "query injection", value: "c?comp=list", want: false},
		{name: "fragment injection", value: "c#frag", want: false},
		{name: "space", value: "my container", want: false},
		{name: "unknown dollar prefix", value: "$other", want: false},
		{name: "dollar hyphen", value: "$-bad", want: false},
		{name: "uppercase reserved", value: "$ROOT", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, storename.ValidAzureContainer(tt.value))
		})
	}
}
