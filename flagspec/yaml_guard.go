package flagspec

import (
	"errors"
	"fmt"
)

// errYAMLPanic is wrapped when gopkg.in/yaml.v3 panics while decoding valid-syntax input such as an unhashable merge
// key.
var errYAMLPanic = errors.New("yaml decode panic")

// guardYAML runs decode and converts any panic from gopkg.in/yaml.v3 into an error wrapping [errYAMLPanic].
func guardYAML(decode func() error) error {
	var out error

	func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				out = fmt.Errorf("%w: %T", errYAMLPanic, recovered)
			}
		}()

		out = decode()
	}()

	return out
}
