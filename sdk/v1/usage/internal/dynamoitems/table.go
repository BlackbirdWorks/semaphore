package dynamoitems

// The bounds of a table name of DynamoDB.
const (
	minTableName = 3
	maxTableName = 255
)

// ValidTable reports whether DynamoDB accepts the name as a table name.
func ValidTable(name string) bool {
	if len(name) < minTableName || len(name) > maxTableName {
		return false
	}

	for _, char := range name {
		letter := char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= '0' && char <= '9'
		if !letter && char != '_' && char != '-' && char != '.' {
			return false
		}
	}

	return true
}
