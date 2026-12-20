package childtest

// selfPath is the path that starts this test binary, as Linux names it.
func selfPath() (string, error) {
	return "/proc/self/exe", nil
}
