package errtextpkg

import "strings"

func badChecks(err error) bool {
	if err.Error() == "boom" { // want "error text comparison with =="
		return true
	}
	if err.Error() != "ok" { // want "error text comparison with !="
		return true
	}
	if strings.Contains(err.Error(), "timeout") { // want "error text check with strings.Contains"
		return true
	}
	if strings.HasPrefix(err.Error(), "ERR") { // want "error text check with strings.HasPrefix"
		return true
	}
	if strings.HasSuffix(err.Error(), "eof") { // want "error text check with strings.HasSuffix"
		return true
	}
	if strings.EqualFold(err.Error(), "boom") { // want "error text check with strings.EqualFold"
		return true
	}
	return false
}

func okChecks(err error) bool {
	//idioms:allow errtext: provider returns untyped string reply
	return strings.Contains(err.Error(), "custom")
}
