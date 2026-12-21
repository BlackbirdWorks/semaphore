//go:build windows

package helper

import (
	"os"
	"syscall"
)

// enableVirtualTerminalProcessing is the console mode flag that makes a console read colour codes.
const enableVirtualTerminalProcessing = 0x0004

// consoleColor reports whether the console of standard output shows colour codes: standard output must be a console
// and virtual terminal processing must be on or turn on. A console that cannot (an older one) gets no colour, and a
// pipe or a file gets none by default. Standard error is switched on as well when it is a console.
func consoleColor() bool {
	enableConsole(syscall.Handle(os.Stderr.Fd()))

	return enableConsole(syscall.Handle(os.Stdout.Fd()))
}

// enableConsole turns virtual terminal processing on for the console handle. It is false when the handle is not a
// console or when the console refuses.
func enableConsole(handle syscall.Handle) bool {
	var mode uint32

	if syscall.GetConsoleMode(handle, &mode) != nil {
		return false
	}

	if mode&enableVirtualTerminalProcessing != 0 {
		return true
	}

	setMode := syscall.NewLazyDLL("kernel32.dll").NewProc("SetConsoleMode")

	//nolint:errcheck // Win32 SetConsoleMode reports success via non-zero result
	result, _, _ := setMode.Call(uintptr(handle), uintptr(mode|enableVirtualTerminalProcessing))

	return result != 0
}
