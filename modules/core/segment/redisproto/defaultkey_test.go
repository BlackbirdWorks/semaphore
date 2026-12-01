package redisproto_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
)

func TestDefaultKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		prefix string
		layout redisproto.Layout
		want   string
	}{
		{name: "set with the default prefix", layout: redisproto.LayoutSet, want: "semaphore:segment:{vip}"},
		{name: "empty layout is a set", prefix: "p:", want: "p:{vip}"},
		{name: "keys", prefix: "p:", layout: redisproto.LayoutKeys, want: "p:vip:"},
		{name: "keys with the default prefix", layout: redisproto.LayoutKeys, want: "semaphore:segment:vip:"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, redisproto.DefaultKey(tt.prefix, "vip", tt.layout))
		})
	}
}
