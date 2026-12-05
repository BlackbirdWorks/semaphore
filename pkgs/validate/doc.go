// Package validate checks configuration structs against `validate` struct tags and reports every problem as a
// [Violation] with the path of the key in the written document.
//
// One [Validator] wraps one engine of github.com/go-playground/validator/v10. It is built by [New] and extended with
// [Validator.Tag], [Validator.Type] and [Struct] before the first [Validator.Validate]; after that it is read only.
// The package holds no package-level state.
//
// The key of a field is its yaml name (its json name when it has no yaml name). A path is written as the repository
// writes it everywhere: keys joined with a dot, a map key as one more key and a slice index in brackets, for example
// connections.main.sentinel.addresses[1]. The path is found by walking the type, never by looking at a value.
//
// A message is made from the rule that failed and its parameter, never from the value: a value can be a secret.
package validate
