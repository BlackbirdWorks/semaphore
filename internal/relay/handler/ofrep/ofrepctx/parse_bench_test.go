package ofrepctx_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep/ofrepctx"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// BenchmarkParse compares [ofrepctx.Parse] with the standard decoder that the handler falls back to, on the same
// bodies and into the same structure.
func BenchmarkParse(b *testing.B) {
	for _, testCase := range []struct{ name, body string }{
		{"flat", `{"context":{"targetingKey":"user-1234","tier":"vip","version":"2.3.1","country":"fr",` +
			`"plan":"enterprise","beta":true,"age":42,"score":0.75}}`},
		{"nested", `{"context":{"targetingKey":"user-1234","tier":"vip","version":"2.3.1","country":"fr",` +
			`"plan":"enterprise","beta":true,"age":42,"score":0.75,` +
			`"device":{"os":"ios","model":"iphone"},"groups":["staff","early","qa"]}}`},
	} {
		data := []byte(testCase.body)

		b.Run(testCase.name+"/parse", func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				_, ok := ofrepctx.Parse(data)
				require.True(b, ok)
			}
		})

		b.Run(testCase.name+"/standard", func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				var decoded model.OFREPEvalFlagRequest

				err := jsonkit.Unmarshal(data, &decoded)
				require.NoError(b, err)
			}
		})
	}
}
