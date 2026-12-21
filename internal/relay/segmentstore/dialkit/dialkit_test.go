package dialkit_test

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io/fs"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialkit"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
)

const (
	nameUnset = "unset"
	nameSet   = "set"
)

var (
	errRefused     = errors.New("connection refused")
	errUnavailable = errors.New("unavailable")
)

func durationPtr(d time.Duration) *bootstrap.Duration {
	v := bootstrap.Duration(d)

	return &v
}

func TestTLSEnabled(t *testing.T) {
	t.Parallel()

	tests := []struct {
		cfg  *bootstrap.StoreTLS
		name string
		want bool
	}{
		{name: "no TLS section", cfg: nil, want: false},
		{name: "disabled", cfg: &bootstrap.StoreTLS{}, want: false},
		{name: "enabled", cfg: &bootstrap.StoreTLS{Enable: true}, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, dialkit.TLSEnabled(tt.cfg))
		})
	}
}

func TestTLSConfig(t *testing.T) {
	t.Parallel()

	read := dialtest.CABundles(t)

	tests := []struct {
		name           string
		cfg            *bootstrap.StoreTLS
		secrets        bootstrap.LoadOptions
		wantErrIs      error
		wantErrText    string
		wantServerName string
		wantRoots      bool
	}{
		{name: "no CA bundle", cfg: &bootstrap.StoreTLS{Enable: true, ServerName: "db"}, wantServerName: "db"},
		{
			name: "a CA bundle",
			cfg:  &bootstrap.StoreTLS{Enable: true, CABundleFile: "/ca.pem"},
			secrets: bootstrap.LoadOptions{
				ReadFile:           read,
				LookupEnv:          nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			},
			wantRoots: true,
		},
		{
			name: "a CA bundle that cannot be read",
			cfg:  &bootstrap.StoreTLS{Enable: true, CABundleFile: "/nowhere"},
			secrets: bootstrap.LoadOptions{
				ReadFile:           read,
				LookupEnv:          nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			},
			wantErrText: "no such file",
		},
		{
			name: "a CA bundle that is not PEM",
			cfg:  &bootstrap.StoreTLS{Enable: true, CABundleFile: "/notpem"},
			secrets: bootstrap.LoadOptions{
				ReadFile:           read,
				LookupEnv:          nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			},
			wantErrIs: dialkit.ErrNoCertificate,
		},
		{
			name:      "the file system when the secrets give no reader",
			cfg:       &bootstrap.StoreTLS{Enable: true, CABundleFile: "/no/such/dir/ca.pem"},
			wantErrIs: fs.ErrNotExist,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := dialkit.TLSConfig(tt.cfg, tt.secrets)
			if tt.wantErrIs != nil || tt.wantErrText != "" {
				require.Error(t, err)
				assert.Nil(t, got)

				if tt.wantErrIs != nil {
					require.ErrorIs(t, err, tt.wantErrIs)
				}

				assert.Contains(t, err.Error(), tt.wantErrText)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, uint16(tls.VersionTLS12), got.MinVersion)
			assert.Equal(t, tt.wantServerName, got.ServerName)
			assert.Equal(t, tt.wantRoots, got.RootCAs != nil)
		})
	}
}

func TestDialClass(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err  error
		want error
		name string
	}{
		{name: "an unknown authority", err: x509.UnknownAuthorityError{}, want: dialkit.ErrCertificate},
		{name: "a wrong host name", err: x509.HostnameError{}, want: dialkit.ErrCertificate},
		{name: "an invalid certificate", err: x509.CertificateInvalidError{}, want: dialkit.ErrCertificate},
		{
			name: "a certificate that was not verified", err: &tls.CertificateVerificationError{},
			want: dialkit.ErrCertificate,
		},
		{name: "wrapped", err: errors.Join(errRefused, x509.HostnameError{}), want: dialkit.ErrCertificate},
		{name: "a refused connection", err: errRefused, want: errUnavailable},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, dialkit.DialClass(tt.err, errUnavailable))
		})
	}
}

func TestDuration(t *testing.T) {
	t.Parallel()

	tests := []struct {
		in   *bootstrap.Duration
		name string
		want time.Duration
	}{
		{name: nameUnset, in: nil, want: 0},
		{name: nameSet, in: durationPtr(2 * time.Second), want: 2 * time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, dialkit.Duration(tt.in))
		})
	}
}

func TestBound(t *testing.T) {
	t.Parallel()

	tests := []struct {
		in   *bootstrap.Duration
		name string
		want time.Duration
	}{
		{name: nameUnset, in: nil, want: time.Minute},
		{name: "zero", in: durationPtr(0), want: time.Minute},
		{name: nameSet, in: durationPtr(2 * time.Second), want: 2 * time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, dialkit.Bound(tt.in, time.Minute))
		})
	}
}

func TestLookupTimeout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		in   *bootstrap.Duration
		name string
		want time.Duration
	}{
		{name: nameUnset, in: nil, want: bootstrap.DefaultLookupTimeout},
		{name: nameSet, in: durationPtr(10 * time.Millisecond), want: 10 * time.Millisecond},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, dialkit.LookupTimeout(tt.in))
		})
	}
}
