package googlecreds_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"google.golang.org/api/option"

	"github.com/blackbirdworks/semaphore/internal/googlecreds"
)

func TestType(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		want  option.CredentialsType
		creds []byte
	}{
		{name: "authorized user", creds: []byte(`{"type":"authorized_user"}`), want: option.AuthorizedUser},
		{
			name: "impersonated service account", creds: []byte(`{"type":"impersonated_service_account"}`),
			want: option.ImpersonatedServiceAccount,
		},
		{name: "external account", creds: []byte(`{"type":"external_account"}`), want: option.ExternalAccount},
		{name: "service account", creds: []byte(`{"type":"service_account"}`), want: option.ServiceAccount},
		{name: "missing type", creds: []byte(`{"client_email":"test@example.com"}`), want: option.ServiceAccount},
		{name: "unknown type", creds: []byte(`{"type":"other"}`), want: option.ServiceAccount},
		{name: "invalid json", creds: []byte(`{`), want: option.ServiceAccount},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, googlecreds.Type(tt.creds))
		})
	}
}
