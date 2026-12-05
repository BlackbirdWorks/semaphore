package validate

import (
	"net"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// maxPort is the largest TCP port.
const maxPort = 65535

type rule struct {
	check   func(field reflect.Value, param string) bool
	name    string
	message string
}

// baseMessages are the texts of the tags of the library that the repository uses.
func baseMessages() map[string]string {
	return map[string]string{
		"required": "",
		"min":      "expected at least {param}",
		"max":      "expected at most {param}",
		"gt":       "expected more than {param}",
		"gte":      "expected at least {param}",
		"lt":       "expected less than {param}",
		"lte":      "expected at most {param}",
		"eq":       "expected {param}",
		"len":      "expected a length of {param}",
		"oneof":    "allowed values: {param}",
	}
}

func builtinRules() []rule {
	return []rule{
		{name: "filled", message: "", check: filled},
		{name: "hostport", message: "expected host:port", check: onString(hostPort)},
		{
			name: "endpoint", check: onString(endpoint),
			message: "expected an http or https URL or host:port, without credentials",
		},
		{name: "nocreds", message: "credentials in the address are not allowed", check: onString(noCredentials)},
		{name: "addrspace", message: "expected host:port without white space", check: onString(noSpace)},
		{name: "between", message: "", check: between},
		{name: "nospace", message: "expected no white space", check: onString(noSpace)},
		{name: "noblank", message: "expected no white space", check: onString(noBlank)},
		{name: "printable", message: "expected a name without white space", check: onString(printable)},
		{name: "httpurl", message: "expected an http or https URL", check: onString(httpURL)},
		{
			name:    "nouserinfo",
			message: "credentials in the URL are not allowed, use a secret reference",
			check:   onString(noUserInfo),
		},
	}
}

// filled accepts a list, a map or a string that is not empty: required lets an empty list pass. Any other kind
// passes (use required for it).
func filled(field reflect.Value, _ string) bool {
	kind := field.Kind()
	if kind == reflect.Slice || kind == reflect.Map || kind == reflect.Array || kind == reflect.String {
		return field.Len() > 0
	}

	return true
}

// between accepts a number or a duration from the low to the high end of the parameter, both included: between=1s:1m
// or between=0:20. A field of another kind, or a parameter that is no pair of the kind, fails.
func between(field reflect.Value, param string) bool {
	low, high, found := strings.Cut(param, ":")
	if !found {
		return false
	}

	if field.Type() == reflect.TypeFor[time.Duration]() {
		lowDuration, lowErr := time.ParseDuration(low)
		highDuration, highErr := time.ParseDuration(high)
		value := time.Duration(field.Int())

		return lowErr == nil && highErr == nil && value >= lowDuration && value <= highDuration
	}

	lowNumber, lowErr := strconv.ParseInt(low, 10, 64)
	highNumber, highErr := strconv.ParseInt(high, 10, 64)

	return field.CanInt() && lowErr == nil && highErr == nil && field.Int() >= lowNumber && field.Int() <= highNumber
}

// onString makes a rule of a check on a string; a field of another kind fails the rule.
func onString(check func(string) bool) func(reflect.Value, string) bool {
	return func(field reflect.Value, _ string) bool {
		return field.Kind() == reflect.String && check(field.String())
	}
}

// hostPort accepts host:port with a host and a plain port from 1 to 65535: no sign, no leading zero.
func hostPort(value string) bool {
	host, port, err := net.SplitHostPort(value)
	if err != nil || host == "" || !plainPort(port) {
		return false
	}

	number, err := strconv.Atoi(port)

	return err == nil && number >= 1 && number <= maxPort
}

// endpoint accepts an http or https URL without credentials, or a host:port without credentials.
func endpoint(value string) bool {
	if strings.Contains(value, "://") {
		return httpURL(value) && noUserInfo(value)
	}

	return noCredentials(value) && hostPort(value)
}

// plainPort reports whether a port is written as digits only, with no sign and no leading zero.
func plainPort(port string) bool {
	if port == "" || strings.IndexFunc(port, func(r rune) bool { return r < '0' || r > '9' }) >= 0 {
		return false
	}

	return port == "0" || port[0] != '0'
}

func noCredentials(value string) bool { return !strings.Contains(value, "@") }

func noSpace(value string) bool { return !strings.ContainsFunc(value, unicode.IsSpace) }

// noBlank rejects the four ASCII blanks: space, tab, carriage return and line feed.
func noBlank(value string) bool { return !strings.ContainsAny(value, " \t\r\n") }

// printable rejects white space and control characters.
func printable(value string) bool {
	return !strings.ContainsFunc(value, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) })
}

// httpURL accepts an http or https URL with a host. The empty string is no URL: combine with omitempty.
func httpURL(value string) bool {
	parsed, err := url.Parse(value)

	return err == nil && (parsed.Scheme == "http" || parsed.Scheme == "https") && parsed.Host != ""
}

// noUserInfo rejects a URL that carries a user name or a password. A text that is no URL passes: httpurl says that.
func noUserInfo(value string) bool {
	parsed, err := url.Parse(value)

	return err != nil || parsed.User == nil
}
