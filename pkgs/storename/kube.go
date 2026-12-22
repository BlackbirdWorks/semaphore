package storename

import (
	"strings"
)

const (
	// MaxKubeLabel is the longest namespace name (a DNS-1123 label).
	MaxKubeLabel = 63
	// MaxKubeName is the longest ConfigMap name (a DNS-1123 subdomain).
	MaxKubeName = 253
)

// ValidKubeNamespace reports whether name is a Kubernetes namespace name: a DNS-1123 label, lowercase letters, digits
// and hyphens, starting and ending with a letter or a digit, at most [MaxKubeLabel] bytes.
func ValidKubeNamespace(name string) bool {
	return len(name) <= MaxKubeLabel && dnsLabel(name)
}

// ValidKubeName reports whether name is the name of a ConfigMap: a DNS-1123 subdomain, labels of lowercase letters,
// digits and hyphens joined by dots, at most [MaxKubeName] bytes.
func ValidKubeName(name string) bool {
	if len(name) > MaxKubeName {
		return false
	}

	for part := range strings.SplitSeq(name, ".") {
		if !dnsLabel(part) {
			return false
		}
	}

	return true
}

// dnsLabel reports whether s is lowercase letters, digits and hyphens that start and end with a letter or a digit.
func dnsLabel(s string) bool {
	if s == "" || s[0] == '-' || s[len(s)-1] == '-' {
		return false
	}

	for _, r := range s {
		if r != '-' && (r < '0' || r > '9') && (r < 'a' || r > 'z') {
			return false
		}
	}

	return true
}
