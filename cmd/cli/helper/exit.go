package helper

import (
	"errors"
	"fmt"
	"io"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

// The exit codes of the commands that report more than success or failure. A command returns an [ExitError] to
// choose one; every other error exits with [ExitFailure].
const (
	// ExitFailure is the exit code of a failure with no more specific code (also bad usage).
	ExitFailure = 1
	// ExitInvalid is the exit code of invalid input: documents, flags or a configuration file.
	ExitInvalid = 2
	// ExitConflict is the exit code of a lost race: another import of the segment is running. Nothing visible changed.
	ExitConflict = 3
	// ExitTransport is the exit code of a failed call to the store (network, access, throttling). Repeating is safe.
	ExitTransport = 4
	// ExitVerify is the exit code of a verification that found problems in the bucket.
	ExitVerify = 5
	// ExitUnknown is the exit code of a change whose outcome is not known (the reply was lost): look before repeating.
	ExitUnknown = 6
)

// ExitError is an error that carries the exit code of the process. A command that returns an error of a library
// (kong, a store client) returns it as an ExitError with the code that the error already asks for ([ExitCodeOf]), so
// that the text is the text of the error and every failure leaves the command with a code.
type ExitError struct {
	// Err is the error to print.
	Err error
	// Code is the exit code.
	Code int
}

type jsonErrorBody struct {
	Code    string   `json:"code"`
	Message string   `json:"message"`
	Details []string `json:"details"`
}

// Error implements error.
func (e *ExitError) Error() string { return e.Err.Error() }

// Unwrap returns the wrapped error.
func (e *ExitError) Unwrap() error { return e.Err }

// WithExitCode wraps err so that the process exits with code. A nil err stays nil.
func WithExitCode(err error, code int) error {
	if err == nil {
		return nil
	}

	return &ExitError{Err: err, Code: code}
}

// ExitCodeOf returns the exit code that err asks for, [ExitFailure] when it asks for none.
func ExitCodeOf(err error) int {
	exit, ok := errors.AsType[*ExitError](err)
	if ok && exit.Code > 0 {
		return exit.Code
	}

	return ExitFailure
}

// JSONErrorName is the stable name of an exit code in the JSON error object.
func JSONErrorName(code int) string {
	switch code {
	case ExitInvalid:
		return "invalid"
	case ExitConflict:
		return "conflict"
	case ExitTransport:
		return "transport"
	case ExitVerify:
		return "bad-state"
	case ExitUnknown:
		return "unknown"
	}

	return "failure"
}

// WriteJSONError writes the error of a failed command as one JSON object on w:
//
//	{"error": {"code": "invalid", "message": "...", "details": ["..."]}}
//
// code is one of invalid, conflict, transport, bad-state, usage or failure. details is never null. The message
// and the details come from the error text, which never holds a secret.
func WriteJSONError(w io.Writer, code string, err error, details []string) error {
	if details == nil {
		details = []string{}
	}

	data, writeErr := jsonkit.MarshalLine(struct {
		Error jsonErrorBody `json:"error"`
	}{Error: jsonErrorBody{Code: code, Message: urlredact.ErrorText(err), Details: details}}, jsonkit.Indented("  "))
	if writeErr != nil {
		return fmt.Errorf("write output: %w", writeErr)
	}

	_, writeErr = w.Write(data)
	if writeErr != nil {
		return fmt.Errorf("write output: %w", writeErr)
	}

	return nil
}
