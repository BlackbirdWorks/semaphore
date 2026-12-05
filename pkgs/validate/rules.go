package validate

import (
	"net"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"unicode"
)

// maxPort is the largest TCP port.
const maxPort = 65535

type rule struct {
	check   func(field reflect.Value, param string) bool
	name    string
	message string
	// parts makes the rule an alias of these rules, run in order: the first that fails is the one that is reported.
	parts string
	// inner is true for a rule that only a [rule.parts] names: no tag of a struct uses it, so the linter need not know it.
	inner bool
}

// The tags of the library whose texts and ranges this package knows.
const (
	keyMin = "min"
	keyMax = "max"
)

// baseMessages are the texts of the tags of the library that the repository uses.
func baseMessages() map[string]string {
	return map[string]string{
		"required":   "",
		"min":        "expected at least {param}",
		"excludes=@": "credentials in the address are not allowed",
		"max":        "expected at most {param}",
		"gt":         "expected more than {param}",
		"gte":        "expected at least {param}",
		"lt":         "expected less than {param}",
		"lte":        "expected at most {param}",
		"eq":         "expected {param}",
		"len":        "expected a length of {param}",
		"oneof":      "allowed values: {param}",
	}
}

// Tags returns the names of the rules that [New] registers besides the tags of the library. The linter must know them
// (revive, struct-tag, in .golangci.yml).
func Tags() []string {
	rules := builtinRules()
	names := make([]string, 0, len(rules))

	for _, rule := range rules {
		if !rule.inner {
			names = append(names, rule.name)
		}
	}

	return names
}

func builtinRules() []rule {
	return []rule{
		{name: "filled", message: "", check: filled},
		{name: "hostport", message: "expected host:port", check: onString(hostPort)},
		{name: "endpoint", parts: "endpointurl,endpointurlcreds,endpointaddrcreds,endpointaddr"},
		{name: "endpointurl", message: "expected an http or https URL", check: onString(urlForm), inner: true},
		{
			name: "endpointurlcreds", message: "credentials in the URL are not allowed, use a secret reference",
			check: onString(urlWithoutCredentials), inner: true,
		},
		{
			name: "endpointaddrcreds", message: "credentials in the address are not allowed",
			check: onString(addressWithoutCredentials), inner: true,
		},
		{name: "endpointaddr", message: "expected host:port", check: onString(addressForm), inner: true},
		{name: "noblank", message: "expected no white space", check: onString(noBlank)},
		{name: "nospace", message: "expected no white space", check: onString(noSpace)},
		{name: "printable", message: "expected a name without white space", check: onString(printable)},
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

// isURL reports whether an endpoint is written as a URL (it has a scheme) and not as host:port.
func isURL(value string) bool { return strings.Contains(value, "://") }

// urlForm: a URL is an http or https URL with a host; a host:port passes.
func urlForm(value string) bool { return !isURL(value) || httpURL(value) }

// urlWithoutCredentials: a URL carries no user name or password; a host:port passes.
func urlWithoutCredentials(value string) bool { return !isURL(value) || noUserInfo(value) }

// addressWithoutCredentials: a host:port carries no credentials; a URL passes.
func addressWithoutCredentials(value string) bool { return isURL(value) || noCredentials(value) }

// addressForm: a host:port has a host and a port; a URL passes.
func addressForm(value string) bool { return isURL(value) || hostPort(value) }

// plainPort reports whether a port is written as digits only, with no sign and no leading zero.
func plainPort(port string) bool {
	if port == "" || strings.IndexFunc(port, func(r rune) bool { return r < '0' || r > '9' }) >= 0 {
		return false
	}

	return port == "0" || port[0] != '0'
}

func noCredentials(value string) bool { return !strings.Contains(value, "@") }

// noBlank rejects the four ASCII blanks: space, tab, carriage return and line feed.
func noBlank(value string) bool { return !strings.ContainsAny(value, " \t\r\n") }

func noSpace(value string) bool { return !strings.ContainsFunc(value, unicode.IsSpace) }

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
