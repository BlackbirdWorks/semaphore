package dynamodbexporter

// The error codes of DynamoDB that the exporter tells apart.
const (
	// codeConditionFailed is the answer to the update of a last use that is older than the stored one: the expected
	// case of the "never moves back" rule, not an error.
	codeConditionFailed = "ConditionalCheckFailedException"
	// codeNoTable is the answer to a write into a table that does not exist.
	codeNoTable = "ResourceNotFoundException"
	// codeValidation is the answer to ONE item that cannot be stored: a key over its size limit, an item over 400 KB,
	// a number that would overflow. A repeat changes nothing.
	codeValidation = "ValidationException"
	// codeCollectionFull is the answer to ONE item whose item collection is over its size limit (a table with a local
	// secondary index; this table has none, so it is a defensive class). A repeat changes nothing.
	codeCollectionFull = "ItemCollectionSizeLimitExceededException"
)
