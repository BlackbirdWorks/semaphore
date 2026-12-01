package redisproto

// Class is the kind of failure of a call.
type Class uint8

const (
	// ClassNone means no failure.
	ClassNone Class = iota
	// ClassCanceled means the context of the caller ended (cancelled or its own deadline passed).
	ClassCanceled
	// ClassTimeout means the per-call timeout of the provider (or a network timeout) passed.
	ClassTimeout
	// ClassUnavailable means the store could not be reached or the connection broke.
	ClassUnavailable
	// ClassServer means the store answered with an error (no permission, wrong key type, loading, cluster down).
	ClassServer
	// ClassProtocol means the store answered with a reply that is not the one the command returns.
	ClassProtocol

	numClasses
)

// Classes lists the failure classes, ClassNone excluded.
func Classes() []Class {
	return []Class{ClassCanceled, ClassTimeout, ClassUnavailable, ClassServer, ClassProtocol}
}

// String implements [fmt.Stringer].
func (c Class) String() string {
	switch c {
	case ClassNone:
		return "none"
	case ClassCanceled:
		return "canceled"
	case ClassTimeout:
		return "timeout"
	case ClassUnavailable:
		return "unavailable"
	case ClassServer:
		return "server"
	case ClassProtocol:
		return "protocol"
	case numClasses:
		return "invalid"
	}

	return "invalid"
}

// AnsweredError is the text of a failure in which the store answered with an error about one set: the store works (see
// [segment.IsStoreAnswered]). The sentinels ErrServer and ErrProtocol of the providers are of this type.
type AnsweredError string

// Error implements error.
func (e AnsweredError) Error() string { return string(e) }

// StoreAnswered implements the interface of [segment.IsStoreAnswered].
func (AnsweredError) StoreAnswered() bool { return true }
