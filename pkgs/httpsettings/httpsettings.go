// Package httpsettings is the `client` section of the connections that talk HTTP: it sets the plain fields of an
// [http.Transport] from a YAML mapping, through [optyaml]. The section tunes the connection pool and the waits of the
// transport. It never changes where a connection goes, how it logs in or which certificates it trusts, and the
// guards that the caller puts around the transport (the loopback check of the dialer, the redirect policy, the size
// limits of the body, the tracing wrapper) are not fields of it, so no key can remove them.
package httpsettings

import (
	"fmt"
	"maps"
	"net/http"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/optyaml"
)

// The reasons that a field of the transport is refused.
const (
	reasonWhere = "the client section never changes where a connection goes: it has no proxy"
	reasonTLS   = "use tls: the client section never changes the certificates or the TLS version"
	reasonDial  = "the dialer carries the address checks of the relay"
	reasonFixed = "fixed by the relay"
	reasonSizes = "its sizes are not bounded for the relay"
)

// The ends of the ranges of the section.
const (
	connsMax  = 1024
	bufferMax = 1 << 20
	idleMax   = 24 * time.Hour
	waitMax   = time.Minute
)

// Policy classifies the fields of [http.Transport] for the client section. typed names the settings that the
// connection has a key of its own for, with the text that tells which key to use: each is refused. A field that the
// policy leaves out of both lists must be a plain value with a range (the tests of the package walk the struct).
// root is the path that the messages start with ("client" for a connection, "client.http" for a section inside one).
func Policy(typed map[string]string, root string) optyaml.Policy {
	refused := map[string]string{
		"Proxy":                  reasonWhere,
		"OnProxyConnectResponse": reasonWhere,
		"ProxyConnectHeader":     reasonWhere,
		"GetProxyConnectHeader":  reasonWhere,
		"TLSClientConfig":        reasonTLS,
		"DialContext":            reasonDial,
		"Dial":                   reasonDial,
		"DialTLSContext":         reasonDial,
		"DialTLS":                reasonDial,
		"TLSNextProto":           reasonTLS,
		"Protocols":              reasonFixed,
		"HTTP2":                  reasonSizes,
		"DisableCompression":     reasonFixed + ": the checksums of the objects cover the bytes as served",
		"MaxResponseHeaderBytes": reasonFixed + ": a size limit of the relay",
	}

	maps.Copy(refused, typed)

	bounds := map[string]optyaml.Range{
		"MaxIdleConns":          {Min: 0, Max: connsMax},
		"MaxIdleConnsPerHost":   {Min: 0, Max: connsMax},
		"MaxConnsPerHost":       {Min: 0, Max: connsMax},
		"IdleConnTimeout":       {Min: 0, Max: int64(idleMax)},
		"ExpectContinueTimeout": {Min: 0, Max: int64(waitMax)},
		"WriteBufferSize":       {Min: 0, Max: bufferMax},
		"ReadBufferSize":        {Min: 0, Max: bufferMax},
	}

	// the two waits that a connection may have a typed setting for are bounded when it has none; as for every wait of
	// the section, 0s is accepted and means that the transport sets no limit on that wait (net/http: zero is no timeout)
	for _, name := range []string{"TLSHandshakeTimeout", "ResponseHeaderTimeout"} {
		if _, isTyped := typed[name]; !isTyped {
			bounds[name] = optyaml.Range{Min: 0, Max: int64(waitMax)}
		}
	}

	return optyaml.Policy{Root: root, Refused: refused, Bounds: bounds}
}

// Apply sets the fields of the transport that raw names, all or none. typed is the text for the keys that the
// connection has a setting of its own for and root the start of the paths of the messages ([Policy]); a nil raw
// changes nothing.
func Apply(transport *http.Transport, raw map[string]any, typed map[string]string, root string) error {
	if len(raw) == 0 {
		return nil
	}

	err := optyaml.Decode(transport, raw, Policy(typed, root))
	if err != nil {
		return fmt.Errorf("decode http transport settings: %w", err)
	}

	return nil
}

// Check reports the error that [Apply] would give for raw, without a transport: it is for a caller that builds the
// transport later, or not at all, and must still stop a bad section at the start.
func Check(raw map[string]any, typed map[string]string, root string) error {
	var scratch http.Transport

	return Apply(&scratch, raw, typed, root)
}
