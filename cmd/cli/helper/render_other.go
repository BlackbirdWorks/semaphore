//go:build !windows

package helper

// consoleColor reports whether the platform can show colour codes: always, outside Windows.
func consoleColor() bool {
	return true
}
