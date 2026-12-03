package googlecreds

import (
	jsonv2 "encoding/json/v2"

	"google.golang.org/api/option"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// Type inspects the "type" field of a Google credentials JSON blob and maps it to the option.CredentialsType expected
// by option.WithAuthCredentialsJSON. It defaults to ServiceAccount, which is the most common credential shape, when the
// type is missing or unrecognized.
func Type(creds []byte) option.CredentialsType {
	var parsed struct {
		Type string `json:"type"`
	}

	err := jsonv2.Unmarshal(creds, &parsed, jsonkit.Lenient())
	if err != nil {
		return option.ServiceAccount
	}

	switch parsed.Type {
	case "authorized_user":
		return option.AuthorizedUser
	case "impersonated_service_account":
		return option.ImpersonatedServiceAccount
	case "external_account":
		return option.ExternalAccount
	default:
		return option.ServiceAccount
	}
}
