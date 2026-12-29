// Package weborigin reads the origin of an http or https URL that goes into a content security policy.
package weborigin

import (
	"errors"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"unicode/utf8"

	"golang.org/x/net/idna"
)

// The reasons a URL is refused. Their texts never hold any part of the URL.
var (
	ErrURL      = errors.New("expected an http or https URL")
	ErrUserInfo = errors.New("credentials in the URL are not allowed")
	ErrHost     = errors.New("the host must be a DNS name of ASCII letters, digits, hyphens and dots " +
		"(an internationalised name in punycode) or an IPv4 address")
	ErrIPv6 = errors.New("an IPv6 address is not allowed, as a content security policy cannot name it: " +
		"use a DNS name or an IPv4 address")
	ErrPort  = errors.New("the port must be a number from 1 to 65535")
	ErrQuery = errors.New("a query or a fragment is not allowed")
)

// Parse returns the origin, scheme://host[:port], of raw. It is built from the checked parts and in lower case, so it
// holds only what a host source of a content security policy can carry. A path is allowed and is not part of it.
func Parse(raw string) (string, error) {
	parsed, err := url.Parse(raw)

	switch {
	case err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "":
		return "", ErrURL
	case parsed.User != nil:
		return "", ErrUserInfo
	case strings.ContainsAny(raw, "?#"):
		return "", ErrQuery
	case strings.HasPrefix(parsed.Host, "["):
		return "", ErrIPv6
	}

	host, err := checkHost(parsed.Hostname())
	if err != nil {
		return "", err
	}

	if !strings.Contains(parsed.Host, ":") {
		return parsed.Scheme + "://" + host, nil
	}

	port, err := strconv.ParseUint(parsed.Port(), 10, 16)
	if err != nil || port == 0 {
		return "", ErrPort
	}

	return parsed.Scheme + "://" + net.JoinHostPort(host, strconv.FormatUint(port, 10)), nil
}

// checkHost returns the host in lower case: an IPv4 address, or a DNS name as RFC 1123 has it.
func checkHost(host string) (string, error) {
	// an address with colons never gets here without brackets: url.Parse refuses it or splits it at the last one
	addr, err := netip.ParseAddr(host)
	if err == nil && addr.Is4() {
		return host, nil
	}

	// refused before lower-casing, which maps some other letters to ASCII ones (the Kelvin sign to k)
	if strings.ContainsFunc(host, func(r rune) bool { return r >= utf8.RuneSelf }) {
		return "", ErrHost
	}

	lower := strings.ToLower(host)
	profile := idna.New(idna.StrictDomainName(true), idna.ValidateLabels(true), idna.CheckHyphens(true),
		idna.VerifyDNSLength(true))

	// a name that the library rewrites was not given in ASCII
	ascii, err := profile.ToASCII(lower)
	if err != nil || ascii != lower {
		return "", ErrHost
	}

	// a browser reads a name whose last label is a number as an IPv4 address, which this one is not
	if isNumber(lower[strings.LastIndexByte(lower, '.')+1:]) {
		return "", ErrHost
	}

	return lower, nil
}

// isNumber says if the URL standard reads a lower case label as a number, of any size: decimal digits, or 0x followed
// by hexadecimal digits or by nothing.
func isNumber(label string) bool {
	digits := "0123456789"
	if rest, ok := strings.CutPrefix(label, "0x"); ok {
		label, digits = rest, "0123456789abcdef"
	} else if label == "" {
		return false
	}

	return strings.Trim(label, digits) == ""
}
