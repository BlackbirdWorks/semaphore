// Package cloudtimeout holds the default request timeout of the integrations that talk to a cloud or database
// service: the flag source stores and the exporters share it, so none of them has to import the other's package.
package cloudtimeout

import (
	"time"
)

// Default bounds one request to a cloud or database service (for a flag source store: from the request to the last
// byte), when the settings of the integration name no timeout.
const Default = 30 * time.Second
