package semaphore_test

import (
	"math/big"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// numberBodyOf is a feature event whose value is the number literal, as a caller sends it.
func numberBodyOf(literal string) []byte { return numberBody(literal) }

// TestCollectEvalData_NumberRange gives the collector the numbers around the largest float64 and the spellings that
// are not numbers: it takes or refuses each as the reference does (a number that does not fit a float64 is refused),
// and counts the same events.
func TestCollectEvalData_NumberRange(t *testing.T) {
	t.Parallel()

	// the first integer that does not fit: 2^1024 - 2^970, halfway to the next power of two
	first := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 1024), new(big.Int).Lsh(big.NewInt(1), 970))
	below := new(big.Int).Sub(first, big.NewInt(1)).String()
	above := new(big.Int).Add(first, big.NewInt(1)).String()
	digits := first.String()

	tests := []struct {
		name    string
		literal string
	}{
		{name: "the first integer that does not fit", literal: digits},
		{name: "one less", literal: below},
		{name: "one more", literal: above},
		{name: "the largest float64", literal: "1.7976931348623157e308"},
		{name: "the first that does not fit, as a float", literal: "1.7976931348623158e308"},
		{name: "just above the first that does not fit", literal: "1.7976931348623159e308"},
		{
			name: "the first, with a long fraction of zeros",
			literal: "1.7976931348623158079372897140530341507993413271003782693617377898044496829276475094664901" +
				"797758720709633028641669288791094655554785194040263065748867150582068190890200070838367627" +
				"385484581771153176447573027006985557136695962284291481986083493647529271907416844436551070" +
				"43427115596996980930428801779041744977920000",
		},
		{name: "a float with the digits of the first, below", literal: "0." + digits[:309] + "e309"},
		{
			name: "a fraction that moves the point",
			literal: "179769313486231580793728971405303415079934132710037826936173778980444968292764750946649017" +
				"977587207096330286416692887910946555547851940402630657488671505820681908902000708383676273" +
				"854845817711531764475730270069855571366959622842914819860834936475292719074168444365510704" +
				"34271155969969809304288017790417449779.2e2",
		},
		{name: "ten to the 308", literal: "1e308"},
		{name: "ten to the 309", literal: "1e309"},
		{name: "a hundred to the 155", literal: "10e308"},
		{name: "a shifted mantissa", literal: "0.001e312"},
		{name: "a shifted mantissa that fits", literal: "0.001e310"},
		{name: "a negative one", literal: "-1e309"},
		{name: "a negative that fits", literal: "-1e308"},
		{name: "a plus sign", literal: "+1e309"},
		{name: "a huge negative exponent", literal: "1e-99999999999999999999"},
		{name: "a huge exponent", literal: "1e99999999999999999999"},
		{name: "a huge exponent of zero", literal: "0e99999999999999999999"},
		{name: "zeros with a huge exponent", literal: "0.000e99999999999999999999"},
		{name: "301 digits", literal: strings.Repeat("9", 301)},
		{name: "310 digits", literal: strings.Repeat("9", 310)},
		{name: "309 nines", literal: strings.Repeat("9", 309)},
		{name: "308 nines", literal: strings.Repeat("9", 308)},
		{name: "a long run of zeros then one", literal: "0." + strings.Repeat("0", 400) + "1"},
		{name: "an integer of zeros", literal: strings.Repeat("0", 400)},
		{
			name:    "a long mantissa with an exponent that does not bring it back",
			literal: strings.Repeat("3", 20000) + "e-1000",
		},
		{
			name:    "a long mantissa with a capped exponent",
			literal: strings.Repeat("3", 20000) + "e-99999999999999999999",
		},
		{name: "a long fraction", literal: "1." + strings.Repeat("3", 400)},
		{name: "an exponent without digits", literal: "1e"},
		{name: "an exponent with a sign only", literal: "1e+"},
		{name: "two points", literal: "1.2.3e400"},
		{name: "a point only", literal: ".e400"},
		{name: "a point with an exponent", literal: ".5e400"},
		{name: "a trailing point", literal: "5.e400"},
		{name: "two signs", literal: "--1e400"},
		{name: "a sign in the middle", literal: "1-e400"},
		{name: "a second exponent", literal: "1e4e400"},
		{name: "an exponent with a fraction", literal: "1e4.5"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			body := numberBodyOf(tt.literal)
			want, counted := referenceAnswer(body)

			assert.Equal(t, want, describeCollect(t, body), "the answer")
			assert.Equal(t, counted, describeCounters(t, body), "the counters")
		})
	}
}
