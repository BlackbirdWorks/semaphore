package corehttp_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/api/middleware"
	ofrephandler "github.com/blackbirdworks/semaphore/cmd/relayproxy/handler/ofrep"
	controller "github.com/blackbirdworks/semaphore/cmd/relayproxy/handler/semaphore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
)

// tierVIP is the tier attribute of the requests that the targeting rules of the flags match.
const tierVIP = "vip"

// answer is what a client receives.
type answer struct {
	contentType string
	etag        string
	body        string
	status      int
}

// endpoints are the handlers of the evaluation endpoints over a resolver.
type endpoints struct {
	eval *controller.FlagEval
	all  *controller.AllFlags
	bulk http.Handler
	one  ofrephandler.EvaluateCtrl
}

func newEndpoints(resolver service.FlagSetResolver) *endpoints {
	ctrl := ofrephandler.NewOFREPEvaluate(resolver, &metric.Metrics{}, ofrephandler.EventStream{})

	return &endpoints{
		bulk: middleware.ETag()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			err := ctrl.BulkEvaluate(w, r)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)

				return
			}
		})),
		one:  ctrl,
		eval: controller.NewFlagEval(resolver, &metric.Metrics{}),
		all:  controller.NewAllFlags(resolver, &metric.Metrics{}),
	}
}

func record(rec *httptest.ResponseRecorder) answer {
	return answer{
		status: rec.Code, contentType: rec.Header().Get(contentType), etag: rec.Header().Get("ETag"),
		body: rec.Body.String(),
	}
}

func postBody(tb testing.TB, path, body string) *http.Request {
	tb.Helper()

	req := httptest.NewRequestWithContext(tb.Context(), http.MethodPost, path, strings.NewReader(body))
	req.Header.Set(contentType, "application/json")
	req.Header.Set(xAPIKey, tenantKey)

	return req
}

// evalContext is a context of the requests: its targeting key and its tier attribute (none for an empty one).
type evalContext struct {
	key, tier string
}

// ofrep is the OFREP context object, v1 the user of the version 1 requests (with the flag list, when there is one).
func (c evalContext) ofrep(list []string) string {
	fields := []string{}
	if c.key != "" {
		fields = append(fields, `"targetingKey":`+strconv.Quote(c.key))
	}

	if c.tier != "" {
		fields = append(fields, `"tier":`+strconv.Quote(c.tier))
	}

	if list != nil {
		fields = append(fields, `"semaphore":{"flagList":`+quoteAll(list)+`}`)
	}

	return `{"context":{` + strings.Join(fields, ",") + `}}`
}

func (c evalContext) v1(list []string) string {
	custom := []string{}
	if c.tier != "" {
		custom = append(custom, `"tier":`+strconv.Quote(c.tier))
	}

	if list != nil {
		custom = append(custom, `"semaphore":{"flagList":`+quoteAll(list)+`}`)
	}

	return `{"evaluationContext":{"key":` + strconv.Quote(c.key) + `,"custom":{` + strings.Join(custom, ",") +
		`}},"defaultValue":false}`
}

// quoteAll is the JSON array of the strings.
func quoteAll(values []string) string {
	quoted := make([]string, len(values))
	for i, value := range values {
		quoted[i] = strconv.Quote(value)
	}

	return "[" + strings.Join(quoted, ",") + "]"
}

// ask sends every evaluation request of the tests to the endpoints and returns the answers by request: the bulk
// requests (all flags, a list of flags and a list with a name that is not a flag), and for each flag and each context
// the OFREP, version 1 and all flags answers.
func ask(tb testing.TB, ends *endpoints, flags []string, contexts []evalContext) map[string]answer {
	tb.Helper()

	got := map[string]answer{}

	unknown := append(slices.Clone(flags), "no-such-flag")

	for _, user := range contexts {
		prefix := fmt.Sprintf("[%s|%s] ", user.key, user.tier)

		rec := httptest.NewRecorder()
		ends.bulk.ServeHTTP(rec, postBody(tb, pathOFREPBulk, user.ofrep(nil)))
		got[prefix+"ofrep bulk"] = record(rec)

		rec = httptest.NewRecorder()
		ends.bulk.ServeHTTP(rec, postBody(tb, pathOFREPBulk, user.ofrep(unknown)))
		got[prefix+"ofrep bulk list"] = record(rec)

		rec = httptest.NewRecorder()
		require.NoError(tb, ends.all.Handler(rec, postBody(tb, pathAllFlags, user.v1(nil))))
		got[prefix+"v1 all"] = record(rec)

		rec = httptest.NewRecorder()
		require.NoError(tb, ends.all.Handler(rec, postBody(tb, pathAllFlags, user.v1(unknown))))
		got[prefix+"v1 all list"] = record(rec)

		for _, flag := range unknown {
			req := postBody(tb, pathOFREPOne+flag, user.ofrep(nil))
			req.SetPathValue("flagKey", flag)

			rec = httptest.NewRecorder()
			err := ends.one.Evaluate(rec, req)
			got[prefix+"ofrep "+flag] = answerOrError(rec, err)

			req = postBody(tb, fmt.Sprintf(pathEval, flag), user.v1(nil))
			req.SetPathValue("flagKey", flag)

			rec = httptest.NewRecorder()
			err = ends.eval.Handler(rec, req)
			got[prefix+"v1 "+flag] = answerOrError(rec, err)
		}
	}

	return got
}

// answerOrError is the answer of a handler: an error of the handler is part of it (the same error, whatever the path).
func answerOrError(rec *httptest.ResponseRecorder, err error) answer {
	out := record(rec)
	if err != nil {
		out.body += " | error: " + err.Error()
	}

	return out
}

func flagNames(flagsYAML string) []string {
	var names []string

	for line := range strings.SplitSeq(flagsYAML, "\n") {
		if strings.HasSuffix(line, ":") && !strings.HasPrefix(line, " ") {
			names = append(names, strings.TrimSuffix(line, ":"))
		}
	}

	return names
}
