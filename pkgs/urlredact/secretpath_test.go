package urlredact_test

import (
	"fmt"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

func TestSecretPath(t *testing.T) {
	t.Parallel()

	const raw = "https://user:SECRETMARKER-pw@hooks.slack.example/services/SECRETMARKER-t?k=SECRETMARKER#f"

	parsed, err := url.Parse(raw)
	require.NoError(t, err)

	tests := []struct {
		name string
		path urlredact.SecretPath
		want string
	}{
		{name: "parsed", path: urlredact.NewSecretPath(parsed), want: "https://hooks.slack.example"},
		{name: "raw", path: urlredact.ParseSecretPath(raw), want: "https://hooks.slack.example"},
		{name: "unparsable", path: urlredact.ParseSecretPath("http://u:SECRETMARKER@h:bad/x"), want: urlredact.RedactedURL},
		{name: "nil", path: urlredact.NewSecretPath(nil), want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.path.String())
			assert.Equal(t, tt.want, fmt.Sprintf("%v", tt.path))
			assert.Equal(t, tt.want, fmt.Sprintf("%+v", tt.path))
			assert.Equal(t, tt.want, fmt.Sprintf("%#v", tt.path))
			assert.Equal(t, tt.want, fmt.Sprint(tt.path))
			assert.Equal(t, tt.want, tt.path.LogValue().String())

			text, textErr := tt.path.MarshalText()
			require.NoError(t, textErr)
			assert.Equal(t, tt.want, string(text))
		})
	}
}
