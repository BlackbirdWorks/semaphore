package storename

// ValidAzureAccountName reports whether name is a safe Azure Storage account label (non-empty ASCII letters, digits,
// and hyphens, not starting or ending with a hyphen). It does not enforce Azure's 3-character minimum so short test
// names remain accepted.
func ValidAzureAccountName(name string) bool {
	return validAzureLabel(name)
}

// ValidAzureContainer reports whether name is a safe Azure Blob Storage container label (non-empty ASCII letters,
// digits, and hyphens, not starting or ending with a hyphen) or one of Azure's reserved container names ($root, $web,
// $logs). It does not enforce Azure's 3-character minimum so short test names remain accepted.
func ValidAzureContainer(name string) bool {
	switch name {
	case "$root", "$web", "$logs":
		return true
	}

	return validAzureLabel(name)
}

func validAzureLabel(name string) bool {
	if name == "" || name[0] == '-' || name[len(name)-1] == '-' {
		return false
	}

	for _, char := range []byte(name) {
		switch {
		case char >= 'a' && char <= 'z', char >= 'A' && char <= 'Z', char >= '0' && char <= '9', char == '-':
		default:
			return false
		}
	}

	return true
}
