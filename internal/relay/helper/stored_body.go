package helper

// StoredBody is a response body that is already the encoded JSON document the endpoint sends, final newline included
// (what the JSON encoder of the relay writes for the value). The JSON format of the relay writes these bytes as they
// are, in one write, instead of encoding the value again. The bytes are shared between requests and READ-ONLY: a body
// stores them once and never changes them.
type StoredBody interface {
	// StoredJSON returns the bytes to send, or nil when the value has none and must be encoded.
	StoredJSON() []byte
}
