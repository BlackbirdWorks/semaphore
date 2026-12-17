package storename

const (
	// MinDynamoTable is the shortest table name DynamoDB accepts, in bytes.
	MinDynamoTable = 3
	// MaxDynamoTable is the longest table name DynamoDB accepts, in bytes.
	MaxDynamoTable = 255
)

// ValidDynamoTable reports whether name is a DynamoDB table name: 3 to 255 bytes of ASCII letters, digits, underscore,
// hyphen and dot.
func ValidDynamoTable(name string) bool {
	if len(name) < MinDynamoTable || len(name) > MaxDynamoTable {
		return false
	}

	for _, char := range []byte(name) {
		switch {
		case char >= 'a' && char <= 'z', char >= 'A' && char <= 'Z', char >= '0' && char <= '9',
			char == '_', char == '-', char == '.':
		default:
			return false
		}
	}

	return true
}
