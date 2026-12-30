package weborigin_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/pkgs/weborigin"
)

func TestParse(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		raw     string
		want    string
	}{
		{name: "name", raw: "https://flags.example.com/base/", want: "https://flags.example.com"},
		{name: "one label", raw: "http://relay:1031", want: "http://relay:1031"},
		{name: "upper case", raw: "HTTP://Flags.Example.COM:80", want: "http://flags.example.com:80"},
		{name: "punycode", raw: "https://xn--bcher-kva.example", want: "https://xn--bcher-kva.example"},
		{name: "IPv4", raw: "http://192.0.2.10:65535", want: "http://192.0.2.10:65535"},
		{name: "leading zero in the port", raw: "http://relay:080", want: "http://relay:80"},
		{name: "no scheme", raw: "flags.example.com", wantErr: weborigin.ErrURL},
		{name: "other scheme", raw: "ftp://flags.example.com", wantErr: weborigin.ErrURL},
		{name: "user info", raw: "https://user@flags.example.com", wantErr: weborigin.ErrUserInfo},
		{name: "fragment", raw: "https://flags.example.com/#a", wantErr: weborigin.ErrQuery},
		{name: "IPv6", raw: "http://[2001:db8::1]", wantErr: weborigin.ErrIPv6},
		{name: "number that is no address", raw: "http://999.1.1.1", wantErr: weborigin.ErrHost},
		{name: "hexadecimal last label", raw: "http://flags.0x1", wantErr: weborigin.ErrHost},
		{name: "upper case hexadecimal last label", raw: "http://flags.0XaF", wantErr: weborigin.ErrHost},
		{name: "empty hexadecimal last label", raw: "http://flags.0x", wantErr: weborigin.ErrHost},
		{name: "hexadecimal host", raw: "http://0x7f000001", wantErr: weborigin.ErrHost},
		{name: "hexadecimal address part", raw: "http://192.0.2.0xa", wantErr: weborigin.ErrHost},
		{name: "huge number as last label", raw: "http://flags.1234567890123456789012345", wantErr: weborigin.ErrHost},
		{name: "octal looking last label", raw: "http://flags.09", wantErr: weborigin.ErrHost},
		{name: "address with a leading zero", raw: "http://192.0.2.010", wantErr: weborigin.ErrHost},
		{name: "address of three parts", raw: "http://192.0.2", wantErr: weborigin.ErrHost},
		{name: "address of five parts", raw: "http://1.192.0.2.10", wantErr: weborigin.ErrHost},
		{name: "address with zero parts", raw: "http://10.0.0.1", want: "http://10.0.0.1"},
		{name: "letters after 0x", raw: "http://flags.0xg", want: "http://flags.0xg"},
		{name: "number before the last label", raw: "http://0x1.example", want: "http://0x1.example"},
		{name: "digits and letters in the last label", raw: "http://flags.1a", want: "http://flags.1a"},
		{name: "empty label", raw: "http://a..b", wantErr: weborigin.ErrHost},
		{name: "trailing dot", raw: "http://example.com.", wantErr: weborigin.ErrHost},
		{name: "leading hyphen", raw: "http://-a.example.com", wantErr: weborigin.ErrHost},
		{name: "encoded letters", raw: "http://b%C3%BCcher.example", wantErr: weborigin.ErrHost},
		{name: "Kelvin sign in the host", raw: "http://\u212A.com", wantErr: weborigin.ErrHost},
		{name: "dotted capital I in the host", raw: "http://\u0130.com", wantErr: weborigin.ErrHost},
		{name: "empty port", raw: "http://relay:", wantErr: weborigin.ErrPort},
		{name: "port zero", raw: "http://relay:0", wantErr: weborigin.ErrPort},
		{name: "two colons", raw: "http://a:b:80", wantErr: weborigin.ErrURL},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := weborigin.Parse(tt.raw)

			assert.Equal(t, tt.want, got)
			assert.ErrorIs(t, err, tt.wantErr)
		})
	}
}
