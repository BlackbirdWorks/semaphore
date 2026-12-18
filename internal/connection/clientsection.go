package connection

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/blackbirdworks/semaphore/pkgs/httpsettings"
	"github.com/blackbirdworks/semaphore/pkgs/optyaml"
)

// The values of the retry mode of the client section.
const (
	RetryModeStandard = "standard"
	RetryModeAdaptive = "adaptive"
)

// minCompressMax is the largest size that the SDK takes for RequestMinCompressSizeBytes (10 MiB).
const minCompressMax = 10485760

// httpKey is the key of the client section that holds the options of the HTTP transport.
const httpKey = "http"

// ClientSettings are the settings of the client section of an AWS backed connection that are plain values in the AWS
// SDK. The section is decoded into this struct of ours, not into the SDK configuration: a key that is not a field of
// it (the endpoint, the credentials, the region, a resolver, a hook) does not exist, and the decoder lists the valid
// ones. The options of the HTTP transport are the nested section `http`, see [httpsettings].
type ClientSettings struct {
	// RetryMode is standard (the default) or adaptive, the client side rate limiting retry mode of the SDK.
	RetryMode string
	// RetryMaxAttempts is a typed setting of the connection: use retry.maxAttempts.
	RetryMaxAttempts int
	// RequestMinCompressSizeBytes is the smallest request body that is compressed.
	RequestMinCompressSizeBytes int64
	// UseDualStackEndpoint and UseFIPSEndpoint choose the dual stack or FIPS variant of the AWS endpoint of the region.
	UseDualStackEndpoint bool
	UseFIPSEndpoint      bool
	// DisableRequestCompression turns the compression of request bodies off.
	DisableRequestCompression bool
	// UsePathStyle is a typed setting of an s3 connection: use pathStyle.
	UsePathStyle bool
	// UseAccelerate, UseARNRegion and DisableMultiRegionAccessPoints are the S3 settings of the same names.
	UseAccelerate                  bool
	UseARNRegion                   bool
	DisableMultiRegionAccessPoints bool
}

// clientSection is a decoded client section: the settings of the SDK, and the section of the HTTP transport as it was
// written (it is applied to the transport when that is built).
type clientSection struct {
	http     map[string]any
	settings ClientSettings
}

// ClientPolicy classifies the fields of [ClientSettings] for a connection of the kind (an s3 connection has the S3
// settings, the other kinds refuse them) and bounds every number. A field that is neither refused nor bounded fails
// the tests that walk the struct.
func ClientPolicy(kind string) optyaml.Policy {
	refused := map[string]string{"RetryMaxAttempts": "use retry.maxAttempts"}

	s3Only := []string{"UseAccelerate", "UseARNRegion", "DisableMultiRegionAccessPoints"}

	if kind == KindS3 {
		refused["UsePathStyle"] = "use pathStyle"
	} else {
		for _, name := range append(s3Only, "UsePathStyle") {
			refused[name] = "only an s3 connection has it"
		}
	}

	return optyaml.Policy{
		Refused: refused,
		Bounds: map[string]optyaml.Range{
			"RequestMinCompressSizeBytes": {Min: 0, Max: minCompressMax},
		},
	}
}

// transportTyped names the keys of the HTTP transport that the connection has a setting of its own for.
func transportTyped() map[string]string {
	return map[string]string{
		"ResponseHeaderTimeout": "use timeouts.request",
		"TLSClientConfig":       "use caBundleFile",
	}
}

// decodeClient decodes the client section of a connection of the kind: all or nothing. The HTTP transport section is
// checked here too, against a transport that is thrown away, so that a bad section stops the start whether or not the
// factory builds the transport (it does not when the caller supplies the HTTP client).
func decodeClient(kind string, raw map[string]any) (clientSection, error) {
	var section clientSection

	if len(raw) == 0 {
		return section, nil
	}

	rest := make(map[string]any, len(raw))

	for key, value := range raw {
		if !strings.EqualFold(key, httpKey) {
			rest[key] = value

			continue
		}

		if section.http != nil {
			return clientSection{}, fmt.Errorf(
				"client.%s: %w: names the same field as %q",
				key,
				optyaml.ErrSetting,
				httpKey,
			)
		}

		mapping, ok := value.(map[string]any)
		if !ok {
			return clientSection{}, fmt.Errorf("client.%s: %w: expected a mapping", key, optyaml.ErrSetting)
		}

		section.http = mapping
	}

	err := optyaml.Decode(&section.settings, rest, ClientPolicy(kind))
	if err != nil {
		return clientSection{}, fmt.Errorf("decode client settings: %w", err)
	}

	switch section.settings.RetryMode {
	case "", RetryModeStandard, RetryModeAdaptive:
	default:
		return clientSection{}, fmt.Errorf("client.retryMode: %w: expected %s or %s", optyaml.ErrSetting,
			RetryModeStandard, RetryModeAdaptive)
	}

	err = httpsettings.Check(section.http, transportTyped(), "client."+httpKey)
	if err != nil {
		return clientSection{}, fmt.Errorf("check http client settings: %w", err)
	}

	return section, nil
}

// transport sets the options of the HTTP section on the transport that the factory built. The section was checked when
// the spec was accepted.
func (s clientSection) transport(transport *http.Transport) error {
	err := httpsettings.Apply(transport, s.http, transportTyped(), "client."+httpKey)
	if err != nil {
		return fmt.Errorf("apply http client settings: %w", err)
	}

	return nil
}

// checkEndpoint refuses the settings that pick another AWS endpoint of the service when the connection names its own
// endpoint: the SDK cannot resolve the two together and the first request would fail.
func (s *ClientSettings) checkEndpoint(endpoint string) error {
	if endpoint == "" {
		return nil
	}

	for _, key := range []struct {
		name string
		on   bool
	}{
		{"useDualStackEndpoint", s.UseDualStackEndpoint},
		{"useFIPSEndpoint", s.UseFIPSEndpoint},
		{"useAccelerate", s.UseAccelerate},
	} {
		if key.on {
			return fmt.Errorf("client.%s: %w: cannot be combined with endpoint", key.name, optyaml.ErrSetting)
		}
	}

	return nil
}

// CheckClient checks the client section of an AWS connection of the kind, as [Factory.Set] does, without any secret,
// client or network: the keys, the ranges, and the keys that cannot be combined with the endpoint. It is for a caller
// that must tell a bad section before the relay starts.
func CheckClient(kind, endpoint string, raw map[string]any) error {
	section, err := decodeClient(kind, raw)
	if err != nil {
		return err
	}

	return section.settings.checkEndpoint(endpoint)
}
