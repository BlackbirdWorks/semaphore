package demo

import (
	"fmt"

	"github.com/open-feature/go-sdk/openfeature"
)

const (
	hintNotFound = "hint: check that -url points at the API port (1031 in the example), not the ops port (1032)"
	// The SDK gives the error of a provider to the caller as plain text: an unreachable relay, a refused key (401,
	// 403), a rate limit and a server error all arrive with the code GENERAL and no error type to tell them apart.
	// Without matching message text they share one hint.
	hintOther = "hint: is the relay running at the address of -url, and is -key the API key of the flag set?"
)

// failure wraps the error of one evaluation: the text of the SDK stays, and one line of advice follows. The kind comes
// from the error code of the evaluation, never from message text. The key is not part of any message.
func failure(flagKey string, code openfeature.ErrorCode, err error) error {
	return fmt.Errorf("evaluate %s: %w\n%s", flagKey, err, hintFor(code))
}

func hintFor(code openfeature.ErrorCode) string {
	if code == openfeature.FlagNotFoundCode {
		return hintNotFound
	}

	return hintOther
}
