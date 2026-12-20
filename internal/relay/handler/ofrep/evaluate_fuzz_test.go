package ofrep_test

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// FuzzOFREPEvaluate checks that any request body sent to the OFREP endpoints
// gets a JSON answer that is not a server error, and never panics the handler.
func FuzzOFREPEvaluate(f *testing.F) {
	requests, err := filepath.Glob(testdataDir + "/ofrep/*.json")
	require.NoError(f, err)

	// the mux redirects a key that is a dot segment: no body
	f.Add(".", "{}", false)
	f.Add("..", "{}", false)

	for _, file := range requests {
		content, readFileErr := os.ReadFile(file)
		require.NoError(f, readFileErr)
		f.Add(numberFlag, string(content), false)
		f.Add("", string(content), true)
	}

	cfg := relaymock.FileConfig(configFlagsLocation)
	cfg.FileFormat = protocol.FormatYAML
	flagsetManager := relaymock.NewDefault(f, &cfg)

	ctrl := ofrep.NewOFREPEvaluate(flagsetManager, &metric.Metrics{}, ofrep.EventStream{})
	mux := http.NewServeMux()
	mux.Handle(postOfrepVOneEvaluate, helper.Handle(ctrl.Evaluate, false))
	mux.Handle("POST /ofrep/v1/evaluate/flags", helper.Handle(ctrl.BulkEvaluate, false))

	f.Fuzz(func(t *testing.T, flagKey, body string, bulk bool) {
		target := ofrepEvaluatePrefix + url.PathEscape(flagKey)
		if bulk {
			target = fixtures.OFREPEvaluateFlagsPath
		}

		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, target, strings.NewReader(body))
		req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)

		assert.Less(t, rec.Code, http.StatusInternalServerError, "body: %s", rec.Body.String())

		if !bulk && (flagKey == "." || flagKey == "..") {
			// the mux cleans the dot segment before the handler runs and redirects: no body for a POST
			assert.Equal(t, http.StatusTemporaryRedirect, rec.Code)
			assert.Equal(t, path.Clean(target), rec.Header().Get("Location"))

			return
		}

		assert.True(t, jsonkit.Valid(rec.Body.Bytes()), "response is not JSON: %s", rec.Body.String())

		if rec.Code == http.StatusOK {
			assertReasonsInEnum(t, rec.Body.Bytes(), bulk)
		}
	})
}

// FuzzOFREPFastDecodeAgrees holds the fast flat reader of the request body to the standard decoder: a body whose
// key "context" is spelled with an escape (\u0063) never takes the fast path, and must get the same status and body
// as the plain one, apart from the byte offset in the text of a syntax error.
// Every answer is a defined OFREP status, and an error answer names a code of the OFREP error set.
func FuzzOFREPFastDecodeAgrees(f *testing.F) {
	requests, err := filepath.Glob(testdataDir + "/ofrep/*.json")
	require.NoError(f, err)

	for _, file := range requests {
		content, readFileErr := os.ReadFile(file)
		require.NoError(f, readFileErr)
		f.Add(numberFlag, string(content), false)
		f.Add("", string(content), true)
	}

	f.Add(numberFlag, `{"context":{"targetingKey":"a","n":1e999}}`, false)
	f.Add(numberFlag, `{"context":{"targetingKey":"a","targetingKey":7}}`, false)
	f.Add(numberFlag, `{"context":{"targetingKey":["a"],"k":{"x":{"y":null}}}}`, false)
	f.Add(numberFlag, `{"context":{"targetingKey":true}}`, true)
	f.Add(numberFlag, "{\"context\":{\"targetingKey\":\"\xff\xfe\"}}", false)
	f.Add(numberFlag, `{"context":{"a":1,}}`, false)
	f.Add(numberFlag, `{"context":{"a":-0,"b":1E+2,"c":0.5e-3}}`, true)
	f.Add(numberFlag, `{"context":{"a":1,"a":"x"}}`, false)
	f.Add(numberFlag, `{"context":{"a":01}}`, false)
	f.Add(numberFlag, `{"context":{"a":1.}}`, true)
	f.Add(numberFlag, `{"context":{"a":-}}`, false)
	f.Add(numberFlag, `{"context":{"":-`, true)
	f.Add(numberFlag, "{\"context\":{\"a\":\"x\ty\"}}", false)
	f.Add(numberFlag, `{"context":{"a":"é","é":1}}`, true)
	f.Add(numberFlag, `{"context":{"a":1}} x`, false)
	f.Add(numberFlag, `{"context":{"a":123456789012345678}}`, true)
	f.Add(numberFlag, `{"context":{"a":1},"context":{"a":2}}`, false)
	f.Add(numberFlag, `{"context":{"a":tru}}`, false)
	f.Add(numberFlag, `{"context":{"targetingKey":"a","tags":["x",{"k":[1,2.5,-0,null]}],`+
		`"o":{"anonymous":true}}}`, false)
	f.Add(numberFlag, `{"context":{"targetingKey":"a","l":[[[[1]]]],"o":{"p":{"q":{}}},`+
		`"d":{"x":1,"x":2}}}`, true)
	f.Add(numberFlag, `{"context":{"targetingKey":[1,2],"key":{"a":[]}}}`, false)
	f.Add(numberFlag, strings.Repeat(`{"context":`, 64)+`{}`+strings.Repeat(`}`, 64), false)

	cfg := relaymock.FileConfig(configFlagsLocation)
	cfg.FileFormat = protocol.FormatYAML
	flagsetManager := relaymock.NewDefault(f, &cfg)

	ctrl := ofrep.NewOFREPEvaluate(flagsetManager, &metric.Metrics{}, ofrep.EventStream{})
	mux := http.NewServeMux()
	mux.Handle(postOfrepVOneEvaluate, helper.Handle(ctrl.Evaluate, false))
	mux.Handle("POST /ofrep/v1/evaluate/flags", helper.Handle(ctrl.BulkEvaluate, false))

	const maxBody = 1 << 16

	// The escape adds five bytes, so the byte offset in the text of a syntax error moves; nothing else may differ.
	offsets := regexp.MustCompile(`offset \d+`)

	call := func(t *testing.T, flagKey, body string, bulk bool) (int, []byte) {
		t.Helper()

		target := ofrepEvaluatePrefix + url.PathEscape(flagKey)
		if bulk {
			target = fixtures.OFREPEvaluateFlagsPath
		}

		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, target, strings.NewReader(body))
		req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)

		return rec.Code, rec.Body.Bytes()
	}

	f.Fuzz(func(t *testing.T, flagKey, body string, bulk bool) {
		if len(body) > maxBody || flagKey == "." || flagKey == ".." {
			t.Skip()
		}

		status, answer := call(t, flagKey, body, bulk)

		assert.Contains(t, []int{
			http.StatusOK, http.StatusBadRequest, http.StatusNotFound, http.StatusRequestEntityTooLarge,
			http.StatusNotModified, http.StatusUnprocessableEntity, http.StatusUnsupportedMediaType,
		}, status, "status %d is not an OFREP status: %s", status, answer)

		if status >= http.StatusBadRequest {
			var parsed struct {
				ErrorCode string `json:"errorCode"`
			}

			require.NoError(t, jsonkit.Unmarshal(answer, &parsed), "error body is not JSON: %s", answer)
			assert.NotEmpty(t, parsed.ErrorCode, "error body has no errorCode: %s", answer)
		}

		trimmed := strings.TrimLeft(body, " \t\r\n")

		rest, ok := strings.CutPrefix(trimmed, "{")
		if !ok {
			return
		}

		rest = strings.TrimLeft(rest, " \t\r\n")

		tail, ok := strings.CutPrefix(rest, `"context"`)
		if !ok {
			return
		}

		escaped := body[:len(body)-len(tail)-len(`"context"`)] + `"\u0063ontext"` + tail
		escapedStatus, escapedAnswer := call(t, flagKey, escaped, bulk)

		assert.Equal(t, status, escapedStatus, "status differs between the fast and the standard decoder")
		assert.JSONEq(t, offsets.ReplaceAllString(string(answer), "offset N"),
			offsets.ReplaceAllString(string(escapedAnswer), "offset N"),
			"answer differs between the fast and the standard decoder")
	})
}

// assertReasonsInEnum holds the reason of every answer to the closed enum of the OFREP schema (a failed item of a bulk
// answer is an evaluationFailure: it has an errorCode and the reason ERROR).
func assertReasonsInEnum(t *testing.T, answer []byte, bulk bool) {
	t.Helper()

	enum := []string{
		flagdef.ReasonStatic, flagdef.ReasonTargetingMatch, flagdef.ReasonSplit, flagdef.ReasonDisabled,
		flagdef.ReasonUnknown,
	}

	type item struct {
		Reason    string `json:"reason"`
		ErrorCode string `json:"errorCode"`
	}

	if !bulk {
		var single item

		require.NoError(t, jsonkit.Unmarshal(answer, &single), "answer: %s", answer)
		assert.Contains(t, enum, single.Reason, "answer: %s", answer)

		return
	}

	var many struct {
		Flags []item `json:"flags"`
	}

	require.NoError(t, jsonkit.Unmarshal(answer, &many), "answer: %s", answer)

	for _, entry := range many.Flags {
		if entry.ErrorCode != "" {
			assert.Equal(t, flagdef.ReasonError, entry.Reason, "answer: %s", answer)

			continue
		}

		assert.Contains(t, enum, entry.Reason, "answer: %s", answer)
	}
}
