package store

import (
	"errors"
)

// repliedError is the error of an answer of the server: it is [ErrReplied] for [errors.Is] and holds the code of the
// answer. Its text is that of [ErrReplied] followed by the code, and nothing else of the answer.
type repliedError struct {
	code string
}

func (e *repliedError) Error() string { return ErrReplied.Error() + " " + e.code }

func (*repliedError) Unwrap() error { return ErrReplied }

// Replied returns the error of an answer of the server with the given code (a SQLSTATE, a reply word). It is for store
// adapters: the code must already be reduced to a short code that holds nothing of the answer (no key, address or
// table). The result is [ErrReplied] for [errors.Is], and [ReplyCode] finds the code in it.
func Replied(code string) error { return &repliedError{code: code} }

// ReplyCode returns the code of the answer of the server that the error holds, found through any wrapping, and false
// when the error holds none (also for a bare [ErrReplied]).
func ReplyCode(err error) (string, bool) {
	replied, ok := errors.AsType[*repliedError](err)
	if !ok {
		return "", false
	}

	return replied.code, true
}
