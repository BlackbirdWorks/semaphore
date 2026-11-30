package semaphore_test

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
)

// hostileShape builds a request body of about the given number of bytes in one shape that a caller can send to make
// a decoder work harder than the size of its body: the body must cost time and memory in proportion to its size.
type hostileShape struct {
	build func(size int) []byte
	name  string
}

const (
	// hostileDepth is the nesting of the deep rows, under the 10,000 levels the JSON decoder allows.
	hostileDepth = 9000
	eventsOpen   = `{"events":[{"kind":"`
	eventsClose  = `}]}`
)

// caseVariant is the spelling of name that has the letter at index k in lower case when bit k of number is set, the
// first letter being the most significant bit: the variants are in the order of their bytes by their number.
func caseVariant(name string, number int) string {
	out := []byte(name)

	for i := range out {
		upper := number>>(len(name)-1-i)&1 == 0
		if upper {
			out[i] = strings.ToUpper(string(out[i]))[0]
		} else {
			out[i] = strings.ToLower(string(out[i]))[0]
		}
	}

	return string(out)
}

// repeated builds an element, as `{"events":[{"kind":"<kind>"` then the members, then the end, until the body has the
// size.
func repeated(kind string, size int, member func(i int) string) []byte {
	var body bytes.Buffer

	body.WriteString(eventsOpen + kind + `"`)

	for i := 0; body.Len() < size; i++ {
		body.WriteString(`,` + member(i))
	}

	body.WriteString(eventsClose)

	return body.Bytes()
}

// numberBody is a feature event whose value is the number literal.
func numberBody(literal string) []byte {
	return []byte(eventsOpen + `feature","key":"pub","value":` + literal + eventsClose)
}

func nested(open, closer string, depth int, inner string) string {
	return strings.Repeat(open, depth) + inner + strings.Repeat(closer, depth)
}

// hostileShapes are the bodies of the rows that guard the cost of the collector.
func hostileShapes() []hostileShape {
	const trackingDetails = "trackingEventDetails"

	return []hostileShape{
		{name: "deep array around a long string in value", build: func(size int) []byte {
			return []byte(eventsOpen + `feature","key":"pub","value":` +
				nested("[", "]", hostileDepth, `"`+strings.Repeat("x", size-2*hostileDepth-64)+`"`) + eventsClose)
		}},
		{name: "deep object around a long string in metadata", build: func(size int) []byte {
			return []byte(eventsOpen + `feature","key":"pub","metadata":{"a":` +
				nested(`{"a":`, "}", hostileDepth, `"`+strings.Repeat("x", size-6*hostileDepth-64)+`"`) +
				`}` + eventsClose)
		}},
		{name: "deep array around a long string in evaluationContext", build: func(size int) []byte {
			return []byte(eventsOpen + `tracking","evaluationContext":{"a":` +
				nested("[", "]", hostileDepth, `"`+strings.Repeat("x", size-2*hostileDepth-64)+`"`) + `}` + eventsClose)
		}},
		{name: "case variants of trackingEventDetails, descending", build: func(size int) []byte {
			count := size / (len(trackingDetails) + 7)

			return repeated("tracking", size, func(i int) string {
				return `"` + caseVariant(trackingDetails, count-i) + `":{}`
			})
		}},
		{name: "case variants of trackingEventDetails, ascending", build: func(size int) []byte {
			return repeated("tracking", size, func(i int) string {
				return `"` + caseVariant(trackingDetails, i) + `":{}`
			})
		}},
		{name: "case variants of every tracking field, descending", build: func(size int) []byte {
			names := []string{
				kindField, contextKindField, userKeyField, creationDateField, keyField, evaluationContextField,
				trackingDetails,
			}

			return repeated("tracking", size, func(i int) string {
				name := names[i%len(names)]

				return `"` + caseVariant(name, 1<<len(name)-1-i/len(names)%(1<<len(name))) + `":null`
			})
		}},
		{name: "case variants of every feature field", build: func(size int) []byte {
			names := []string{
				contextKindField, userKeyField, creationDateField, "variation", "value", defaultField, "version",
				"source",
			}

			return repeated("feature", size, func(i int) string {
				name := names[i%len(names)]

				return `"` + caseVariant(name, i/len(names)%(1<<len(name))) + `":null`
			})
		}},
		{name: "duplicate kind keys", build: func(size int) []byte {
			return repeated("feature", size, func(int) string { return `"kind":"feature"` })
		}},
		{name: "duplicate trackingEventDetails keys", build: func(size int) []byte {
			return repeated("tracking", size, func(int) string { return `"trackingEventDetails":{"a":1}` })
		}},
		{name: "non-ASCII keys naming a field", build: func(size int) []byte {
			return repeated("feature", size, func(int) string { return `"Key":"x"` })
		}},
		{name: "non-ASCII keys of other words", build: func(size int) []byte {
			return repeated("feature", size, func(int) string { return `"ключ":"x"` })
		}},
		{name: "escaped keys naming a field", build: func(size int) []byte {
			return repeated("feature", size, func(int) string { return `"KEY":1` })
		}},
		{name: "huge metadata", build: func(size int) []byte {
			var body bytes.Buffer

			body.WriteString(eventsOpen + `feature","key":"pub","metadata":{"k":0`)

			for i := 1; body.Len() < size; i++ {
				fmt.Fprintf(&body, `,"k%d":%d`, i, i)
			}

			body.WriteString(`}` + eventsClose)

			return body.Bytes()
		}},
		{name: "huge evaluationContext", build: func(size int) []byte {
			var body bytes.Buffer

			body.WriteString(eventsOpen + `tracking","evaluationContext":{"k":0`)

			for i := 1; body.Len() < size; i++ {
				fmt.Fprintf(&body, `,"k%d":%d`, i, i)
			}

			body.WriteString(`}` + eventsClose)

			return body.Bytes()
		}},
		{name: "a huge integer out of the range of a float", build: func(size int) []byte {
			return numberBody(strings.Repeat("9", size-64))
		}},
		{name: "a huge number of zeros before the first digit", build: func(size int) []byte {
			return numberBody("0." + strings.Repeat("0", size-64) + "1")
		}},
		{name: "a huge fraction", build: func(size int) []byte {
			return numberBody("1." + strings.Repeat("7", size-64))
		}},
		{name: "a huge exponent", build: func(size int) []byte {
			return numberBody("1e" + strings.Repeat("9", size-64))
		}},
		{name: "a huge number with a huge exponent", build: func(size int) []byte {
			return numberBody(strings.Repeat("3", size/2-64) + "e-" + strings.Repeat("9", size/2))
		}},
		{name: "an element with unknown fields", build: func(size int) []byte {
			return repeated("feature", size, func(i int) string { return `"u` + strconv.Itoa(i) + `":1` })
		}},
		{name: "many small events", build: func(size int) []byte {
			const event = `{"kind":"feature","key":"pub","userKey":"u","value":true},`

			return []byte(`{"events":[` + strings.Repeat(event, size/len(event)) + `{}]}`)
		}},
	}
}
