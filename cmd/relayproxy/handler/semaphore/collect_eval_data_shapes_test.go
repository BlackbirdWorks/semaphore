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
	name  string
	build func(size int) []byte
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

func nested(open, close string, depth int, inner string) string {
	return strings.Repeat(open, depth) + inner + strings.Repeat(close, depth)
}

// hostileShapes are the bodies of the rows that guard the cost of the collector.
func hostileShapes() []hostileShape {
	const trackingDetails = "trackingEventDetails"

	return []hostileShape{
		{"deep array around a long string in value", func(size int) []byte {
			return []byte(eventsOpen + `feature","key":"pub","value":` +
				nested("[", "]", hostileDepth, `"`+strings.Repeat("x", size-2*hostileDepth-64)+`"`) + eventsClose)
		}},
		{"deep object around a long string in metadata", func(size int) []byte {
			return []byte(eventsOpen + `feature","key":"pub","metadata":{"a":` +
				nested(`{"a":`, "}", hostileDepth, `"`+strings.Repeat("x", size-6*hostileDepth-64)+`"`) + `}` + eventsClose)
		}},
		{"deep array around a long string in evaluationContext", func(size int) []byte {
			return []byte(eventsOpen + `tracking","evaluationContext":{"a":` +
				nested("[", "]", hostileDepth, `"`+strings.Repeat("x", size-2*hostileDepth-64)+`"`) + `}` + eventsClose)
		}},
		{"case variants of trackingEventDetails, descending", func(size int) []byte {
			count := size / (len(trackingDetails) + 7)

			return repeated("tracking", size, func(i int) string {
				return `"` + caseVariant(trackingDetails, count-i) + `":{}`
			})
		}},
		{"case variants of trackingEventDetails, ascending", func(size int) []byte {
			return repeated("tracking", size, func(i int) string {
				return `"` + caseVariant(trackingDetails, i) + `":{}`
			})
		}},
		{"case variants of every tracking field, descending", func(size int) []byte {
			names := []string{"kind", "contextKind", "userKey", "creationDate", "key", "evaluationContext", trackingDetails}

			return repeated("tracking", size, func(i int) string {
				name := names[i%len(names)]

				return `"` + caseVariant(name, 1<<len(name)-1-i/len(names)%(1<<len(name))) + `":null`
			})
		}},
		{"case variants of every feature field", func(size int) []byte {
			names := []string{"contextKind", "userKey", "creationDate", "variation", "value", "default", "version", "source"}

			return repeated("feature", size, func(i int) string {
				name := names[i%len(names)]

				return `"` + caseVariant(name, i/len(names)%(1<<len(name))) + `":null`
			})
		}},
		{"duplicate kind keys", func(size int) []byte {
			return repeated("feature", size, func(int) string { return `"kind":"feature"` })
		}},
		{"duplicate trackingEventDetails keys", func(size int) []byte {
			return repeated("tracking", size, func(int) string { return `"trackingEventDetails":{"a":1}` })
		}},
		{"non-ASCII keys naming a field", func(size int) []byte {
			return repeated("feature", size, func(int) string { return `"Key":"x"` })
		}},
		{"non-ASCII keys of other words", func(size int) []byte {
			return repeated("feature", size, func(int) string { return `"ключ":"x"` })
		}},
		{"escaped keys naming a field", func(size int) []byte {
			return repeated("feature", size, func(int) string { return `"KEY":1` })
		}},
		{"huge metadata", func(size int) []byte {
			var body bytes.Buffer

			body.WriteString(eventsOpen + `feature","key":"pub","metadata":{"k":0`)

			for i := 1; body.Len() < size; i++ {
				fmt.Fprintf(&body, `,"k%d":%d`, i, i)
			}

			body.WriteString(`}` + eventsClose)

			return body.Bytes()
		}},
		{"huge evaluationContext", func(size int) []byte {
			var body bytes.Buffer

			body.WriteString(eventsOpen + `tracking","evaluationContext":{"k":0`)

			for i := 1; body.Len() < size; i++ {
				fmt.Fprintf(&body, `,"k%d":%d`, i, i)
			}

			body.WriteString(`}` + eventsClose)

			return body.Bytes()
		}},
		{"an element with unknown fields", func(size int) []byte {
			return repeated("feature", size, func(i int) string { return `"u` + strconv.Itoa(i) + `":1` })
		}},
		{"many small events", func(size int) []byte {
			const event = `{"kind":"feature","key":"pub","userKey":"u","value":true},`

			return []byte(`{"events":[` + strings.Repeat(event, size/len(event)) + `{}]}`)
		}},
	}
}
