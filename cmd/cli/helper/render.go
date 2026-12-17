package helper

import (
	"strings"
)

const (
	escape = "\x1b["
	reset  = "\x1b[0m"
	// labelWidth is the width of the label of every level, so that the lines of a message line up.
	labelWidth = 7
	// continuationWidth is the width of the blank label of the next lines of a message: the label and its two spaces.
	continuationWidth = labelWidth + 2
)

// style holds the SGR codes of the label and of the message of a level.
type style struct {
	label, message, text string
}

// styleOf gives the label text and the colours of a diagnostic level. The second result is false for the levels
// that are printed as they are.
func styleOf(level Level) (style, bool) {
	switch level {
	case StatusLevel, InfoLevel:
		return style{text: " INFO  ", label: "30;46", message: "96"}, true
	case WarnLevel:
		return style{text: "WARNING", label: "30;43", message: "33"}, true
	case ErrorLevel:
		return style{text: " ERROR ", label: "30;101", message: "91"}, true
	}

	return style{}, false
}

// ColorEnabled reports whether the environment allows coloured output. getenv gives the value of an environment
// variable ([os.Getenv] in production). FORCE_COLOR set to 0, false or none, NO_COLOR set, CLICOLOR=0 and
// TERM=dumb switch colour off; FORCE_COLOR set to another value and CLICOLOR_FORCE force it on; the other cases
// leave it on, also when the output is not a terminal. On Windows the last case needs a console on which virtual
// terminal processing is on or can be turned on (see consoleColor); elsewhere it is on.
func ColorEnabled(getenv func(string) string) bool {
	if decision, decided := colorFromEnv(getenv); decided {
		return decision
	}

	return strings.ToLower(getenv("TERM")) != "dumb" && consoleColor()
}

// colorFromEnv applies the environment-variable rules of [ColorEnabled] that decide without looking at the terminal.
// The second result is false when none of them decides.
func colorFromEnv(getenv func(string) string) (bool, bool) {
	if force := getenv("FORCE_COLOR"); force != "" {
		switch strings.ToLower(force) {
		case "0", "false", "none":
			return false, true
		default:
			return true, true
		}
	}

	if force := getenv("CLICOLOR_FORCE"); force != "" && force != "0" {
		return true, true
	}

	if getenv("NO_COLOR") != "" || getenv("CLICOLOR") == "0" {
		return false, true
	}

	colorTerm := strings.ToLower(getenv("COLORTERM"))
	term := strings.ToLower(getenv("TERM"))

	if strings.Contains(colorTerm, "truecolor") || strings.Contains(colorTerm, "24bit") ||
		strings.Contains(term, "truecolor") || strings.Contains(term, "24bit") || strings.Contains(term, "direct") {
		return true, true
	}

	return false, false
}

// RenderLine gives the text of a line of command output for its level: the lines of the diagnostic levels start
// with a label (INFO, WARNING, ERROR), the other lines are the text itself. withColor adds the colours of the
// label and of the message. A text that ends with newlines gets exactly one.
func RenderLine(level Level, text string, withColor bool) string {
	return renderPrefixed(level, text, withColor)
}

// renderPrefixed does the work of [RenderLine].
func renderPrefixed(level Level, text string, withColor bool) string {
	look, ok := styleOf(level)
	if !ok {
		return text
	}

	body := strings.TrimRight(text, "\n")
	lines := strings.Split(body, "\n")

	for i, line := range lines {
		label := paint(look.label, " "+look.text+" ", withColor)
		if i > 0 {
			label = paint(look.label, strings.Repeat(" ", continuationWidth), withColor)
		}

		lines[i] = label + " " + paint(look.message, line, withColor)
	}

	rendered := strings.Join(lines, "\n")
	if body != text {
		rendered += "\n"
	}

	return rendered
}

// paint wraps text in the SGR codes. Without colour it removes the colour sequences text already holds; with colour
// it keeps them and restores the codes after each reset inside text.
func paint(codes, text string, withColor bool) string {
	if !withColor {
		return stripSGR(text)
	}

	if text == "" {
		return text
	}

	return escape + codes + "m" + strings.ReplaceAll(text, reset, reset+escape+codes+"m") + reset
}

// stripSGR removes the sequences ESC [ digits and semicolons m.
func stripSGR(text string) string {
	out := make([]byte, 0, len(text))

	for i := 0; i < len(text); {
		if end := sgrEnd(text, i); end > i {
			i = end

			continue
		}

		out = append(out, text[i])

		i++
	}

	return string(out)
}

// sgrEnd gives the index after the colour sequence that starts at i, or i when there is none.
func sgrEnd(text string, i int) int {
	if !strings.HasPrefix(text[i:], escape) {
		return i
	}

	for j := i + len(escape); j < len(text); j++ {
		switch c := text[j]; {
		case c == 'm':
			return j + 1
		case c == ';' || (c >= '0' && c <= '9'):
		default:
			return i
		}
	}

	return i
}
