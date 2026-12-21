package api_test

import (
	"bufio"
	"context"
	"embed"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"path"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	accessControlRequestHeaders = "Access-Control-Request-Headers"
	accessControlRequestMethod  = "Access-Control-Request-Method"
	adminV1Flags                = "/admin/v1/flags/validate"
	adminV1Retriever            = "/admin/v1/retriever/refresh"
	bodyNotRecordedN            = "(body not recorded)\n"
	appOrigin                   = "https://app.example"
	debugPprof                  = "/debug/pprof/"
	healthPath                  = "/health"
	httpsExampleCom             = "https://example.com"
	metricsName                 = "metrics"
	nope                        = "/nope"
	ofrepEvaluateNope           = "/ofrep/v1/evaluate/flags/nope"
	ofrepEvaluateTestFlag       = "/ofrep/v1/evaluate/flags/test-flag"
	openfeatureV0Manifest       = "/openfeature/v0/manifest"
	streamV1Sse                 = "/stream/v1/sse/flag/change"
	streamV1Ws                  = "/stream/v1/ws/flag/change"
	swaggerIndexHTML            = "/swagger/index.html"
	textPlain                   = "text/plain"
	v1Allflags                  = "/v1/allflags"
	v1DataCollector             = "/v1/data/collector"
	v1FeatureTest               = "/v1/feature/test-flag/eval"
	v1FlagChange                = "/v1/flag/change"
	v1FlagConfiguration         = "/v1/flag/configuration"
)

const (
	fixtureVersion  = "v0.0.0-fixture"
	fixtureEvalKey  = "fixture-eval-key"
	fixtureAdminKey = "fixture-admin-key"
	flagBody        = `{"evaluationContext":{"key":"user-1"},"defaultValue":false}`
)

// The fixture tests pin what the relay proxy sends for every route and for the requests that no route (or no
// method of a route) serves: status, the headers that are part of the contract and the body. The files in
// testdata/fixtures were captured from the echo implementation, the router migration must not change them.
// UPDATE_FIXTURES=1 rewrites them.

//go:embed testdata/fixtures
var fixturesFS embed.FS

type fixtureCase struct {
	headers map[string]string
	// fixture is the name of the fixture file the answer is compared with, and the name of the row.
	fixture string
	method  string
	path    string
	body    string
	// followETag sends the request twice: the second one carries the ETag of the first as If-None-Match, and the
	// second response is the one recorded.
	followETag bool
	// headersOnly records the status and the headers, the body is a stream that never ends.
	headersOnly bool
	// noBody records the status and the headers only.
	noBody bool
}

func jsonHeaders() map[string]string {
	return map[string]string{protocol.HeaderContentType: protocol.MIMEApplicationJSON}
}

func withHeaders(extra map[string]string) map[string]string {
	h := jsonHeaders()
	maps.Copy(h, extra)

	return h
}

// fixtureOpenCases are served by a relay proxy that has no API keys.
func fixtureOpenCases() []fixtureCase {
	return slices.Concat(
		fixtureOpenSuccessCases(),
		fixtureOpenErrorCases(),
		fixtureOpenRoutingAndMethodCases(),
	)
}

func fixtureOpenSuccessCases() []fixtureCase {
	return []fixtureCase{
		// the 17 routes, success
		{fixture: "allflags_ok.txt", method: http.MethodPost, path: v1Allflags, body: flagBody, headers: jsonHeaders()},
		{
			fixture: "allflags_no_etag.txt", method: http.MethodPost, path: v1Allflags, body: flagBody,
			headers: withHeaders(map[string]string{protocol.HeaderIfNoneMatch: `"x"`}),
		},
		{
			fixture: "eval_ok.txt", method: http.MethodPost, path: v1FeatureTest, body: flagBody,
			headers: jsonHeaders(),
		},
		{
			fixture: "eval_unknown_flag.txt", method: http.MethodPost, path: "/v1/feature/nope/eval", body: flagBody,
			headers: jsonHeaders(),
		},
		{
			fixture: "collector_ok.txt",
			method:  http.MethodPost,
			path:    v1DataCollector,
			body: `{"meta":{"app":"x"},"events":[{"kind":"feature","contextKind":"user","userKey":"u",` +
				`"creationDate":1,"key":"test-flag","variation":"True","value":true,"default":false}]}`,
			headers: jsonHeaders(),
		},
		{fixture: "flag_change_ok.txt", method: http.MethodGet, path: v1FlagChange},
		{fixture: "flag_change_304.txt", method: http.MethodGet, path: v1FlagChange, followETag: true},
		{
			fixture: "configuration_ok.txt",
			method:  http.MethodPost,
			path:    v1FlagConfiguration,
			body:    `{"flags":["test-flag"]}`,
			headers: jsonHeaders(),
		},
		{
			fixture: "configuration_all.txt",
			method:  http.MethodPost,
			path:    v1FlagConfiguration,
			headers: jsonHeaders(),
		},
		{
			fixture: "configuration_304.txt", method: http.MethodPost, path: v1FlagConfiguration,
			headers: jsonHeaders(), followETag: true,
		},
		{fixture: "swagger_index.txt", method: http.MethodGet, path: swaggerIndexHTML, headers: nil},
		{fixture: "swagger_dir_slash.txt", method: http.MethodGet, path: "/swagger/"},
		{fixture: "swagger_openapi.txt", method: http.MethodGet, path: swaggerOpenapiJSON, headers: nil},
		{
			fixture: "ofrep_bulk_ok.txt",
			method:  http.MethodPost,
			path:    fixtures.OFREPEvaluateFlagsPath,
			body:    contextTargetingKeyUserOne,
			headers: jsonHeaders(),
		},
		{
			fixture:    "ofrep_bulk_304.txt",
			method:     http.MethodPost,
			path:       fixtures.OFREPEvaluateFlagsPath,
			body:       contextTargetingKeyUserOne,
			headers:    jsonHeaders(),
			followETag: true,
		},
		{
			fixture: "ofrep_bulk_cors_ok.txt",
			method:  http.MethodPost,
			path:    fixtures.OFREPEvaluateFlagsPath,
			body:    contextTargetingKeyUserOne,
			headers: map[string]string{
				protocol.HeaderContentType: protocol.MIMEApplicationJSON, protocol.HeaderOrigin: httpsExampleCom,
			},
		},
		{
			fixture: "ofrep_bulk_cors_304.txt",
			method:  http.MethodPost,
			path:    fixtures.OFREPEvaluateFlagsPath,
			body:    contextTargetingKeyUserOne,
			headers: map[string]string{
				protocol.HeaderContentType: protocol.MIMEApplicationJSON, protocol.HeaderOrigin: httpsExampleCom,
			},
			followETag: true,
		},
		{
			fixture: "ofrep_eval_ok.txt",
			method:  http.MethodPost,
			path:    ofrepEvaluateTestFlag,
			body:    contextTargetingKeyUserOne,
			headers: jsonHeaders(),
		},
		{
			fixture: "ws_no_upgrade.txt", method: http.MethodGet, path: streamV1Ws,
		},
		{
			fixture: "sse_ok.txt", method: http.MethodGet, path: streamV1Sse, headersOnly: true,
		},
		{fixture: "ws_legacy_no_upgrade.txt", method: http.MethodGet, path: fixtures.WebsocketFlagChangePath},
		{fixture: "metrics.txt", method: http.MethodGet, path: metricsPath, noBody: true},
		{fixture: "health.txt", method: http.MethodGet, path: healthPath},
		{fixture: "info.txt", method: http.MethodGet, path: info},
		{fixture: "manifest_ok.txt", method: http.MethodGet, path: openfeatureV0Manifest},

		// admin routes (no key configured: the admin routes refuse everybody)
		{fixture: "admin_refresh_noauth.txt", method: http.MethodPost, path: adminV1Retriever},
		{
			fixture: "admin_validate_noauth.txt", method: http.MethodPost, path: adminV1Flags,
			headers: jsonHeaders(), body: `{}`,
		},
	}
}

func fixtureOpenErrorCases() []fixtureCase {
	return []fixtureCase{
		// error bodies of the handlers
		{
			fixture: "allflags_bad_json.txt", method: http.MethodPost, path: v1Allflags, body: `{"evaluationContext":`,
			headers: jsonHeaders(),
		},
		{
			fixture: "allflags_wrong_type.txt",
			method:  http.MethodPost,
			path:    v1Allflags,
			body:    `{"evaluationContext":42}`,
			headers: jsonHeaders(),
		},
		{
			fixture: "allflags_no_context.txt", method: http.MethodPost, path: v1Allflags, body: `{}`,
			headers: jsonHeaders(),
		},
		{
			fixture: "allflags_empty_body.txt", method: http.MethodPost, path: v1Allflags, headers: jsonHeaders(),
		},
		{
			fixture: "allflags_legacy_user.txt", method: http.MethodPost, path: v1Allflags,
			body: `{"user":{"key":"u"}}`, headers: jsonHeaders(),
		},
		{
			fixture: "allflags_text_plain.txt", method: http.MethodPost, path: v1Allflags, body: flagBody,
			headers: map[string]string{protocol.HeaderContentType: textPlain},
		},
		{
			fixture: "allflags_charset.txt", method: http.MethodPost, path: v1Allflags, body: flagBody,
			headers: map[string]string{protocol.HeaderContentType: "application/json; charset=utf-8"},
		},
		{
			fixture: "allflags_accept_html.txt", method: http.MethodPost, path: v1Allflags, body: flagBody,
			headers: withHeaders(map[string]string{"Accept": "text/html"}),
		},
		{
			fixture: "allflags_unknown_field.txt", method: http.MethodPost, path: v1Allflags,
			body: `{"evaluationContext":{"key":"u"},"extra":1}`, headers: jsonHeaders(),
		},
		{
			fixture: "eval_bad_json.txt", method: http.MethodPost, path: v1FeatureTest, body: `nope`,
			headers: jsonHeaders(),
		},
		{
			fixture: "eval_no_context.txt", method: http.MethodPost, path: v1FeatureTest, body: `{}`,
			headers: jsonHeaders(),
		},
		{
			fixture: "eval_escaped_key.txt",
			method:  http.MethodPost,
			path:    "/v1/feature/test%2Dflag/eval",
			body:    flagBody,
			headers: jsonHeaders(),
		},
		{
			fixture: "eval_escaped_slash_key.txt",
			method:  http.MethodPost,
			path:    "/v1/feature/a%2Fb/eval",
			body:    flagBody,
			headers: jsonHeaders(),
		},
		{
			fixture: "eval_escaped_colon_key.txt",
			method:  http.MethodPost,
			path:    "/v1/feature/a%3Ab/eval",
			body:    flagBody,
			headers: jsonHeaders(),
		},
		{
			fixture: "eval_unicode_key.txt",
			method:  http.MethodPost,
			path:    "/v1/feature/%C3%A9t%C3%A9/eval",
			body:    flagBody,
			headers: jsonHeaders(),
		},
		{
			fixture: "eval_empty_key.txt", method: http.MethodPost, path: "/v1/feature//eval", body: flagBody,
			headers: jsonHeaders(),
		},
		{
			fixture: "eval_trailing_slash.txt",
			method:  http.MethodPost,
			path:    "/v1/feature/test-flag/eval/",
			body:    flagBody,
			headers: jsonHeaders(),
		},
		{
			fixture: "eval_extra_segment.txt", method: http.MethodPost, path: "/v1/feature/a/b/eval", body: flagBody,
			headers: jsonHeaders(),
		},
		{
			fixture: "collector_bad_json.txt", method: http.MethodPost, path: v1DataCollector, body: `[`,
			headers: jsonHeaders(),
		},
		{
			fixture: "collector_no_events.txt", method: http.MethodPost, path: v1DataCollector, body: `{}`,
			headers: jsonHeaders(),
		},
		{
			fixture: "configuration_bad_json.txt", method: http.MethodPost, path: v1FlagConfiguration, body: `{`,
			headers: jsonHeaders(),
		},
		{
			fixture: "ofrep_bulk_bad_json.txt",
			method:  http.MethodPost,
			path:    fixtures.OFREPEvaluateFlagsPath,
			body:    `{`,
			headers: jsonHeaders(),
		},
		{
			fixture: "ofrep_bulk_no_context.txt",
			method:  http.MethodPost,
			path:    fixtures.OFREPEvaluateFlagsPath,
			body:    `{}`,
			headers: jsonHeaders(),
		},
		{
			fixture: "ofrep_bulk_empty_body.txt",
			method:  http.MethodPost,
			path:    fixtures.OFREPEvaluateFlagsPath,
			headers: jsonHeaders(),
		},
		{
			fixture: "ofrep_bulk_text_plain.txt",
			method:  http.MethodPost,
			path:    fixtures.OFREPEvaluateFlagsPath,
			body:    contextTargetingKeyUserOne,
			headers: map[string]string{protocol.HeaderContentType: textPlain},
		},
		{
			fixture: "ofrep_bulk_flag_list.txt", method: http.MethodPost, path: fixtures.OFREPEvaluateFlagsPath,
			body: `{"context":{"targetingKey":"u","flags":["test-flag"]}}`, headers: jsonHeaders(),
		},
		{
			fixture: "ofrep_eval_empty_key.txt",
			method:  http.MethodPost,
			path:    "/ofrep/v1/evaluate/flags/",
			body:    contextTargetingKeyUserOne,
			headers: jsonHeaders(),
		},
		{
			fixture: "ofrep_eval_not_found.txt",
			method:  http.MethodPost,
			path:    ofrepEvaluateNope,
			body:    contextTargetingKeyUserOne,
			headers: jsonHeaders(),
		},
		{
			fixture: "ofrep_eval_bad_json.txt", method: http.MethodPost, path: ofrepEvaluateTestFlag, body: `{`,
			headers: jsonHeaders(),
		},
		{
			fixture: "ofrep_eval_no_context.txt",
			method:  http.MethodPost,
			path:    ofrepEvaluateTestFlag,
			body:    `{}`,
			headers: jsonHeaders(),
		},
		{
			fixture: "ofrep_eval_escaped_key.txt",
			method:  http.MethodPost,
			path:    "/ofrep/v1/evaluate/flags/test%2Dflag",
			body:    contextTargetingKeyUserOne,
			headers: jsonHeaders(),
		},
		{
			fixture: "ofrep_eval_no_etag.txt",
			method:  http.MethodPost,
			path:    ofrepEvaluateTestFlag,
			body:    contextTargetingKeyUserOne,
			headers: withHeaders(map[string]string{protocol.HeaderIfNoneMatch: `"x"`}),
		},
		{
			fixture:     "ws_bad_apikey_flagset.txt",
			method:      http.MethodGet,
			path:        "/stream/v1/sse/flag/change?apiKey=zzz",
			headersOnly: true,
		},
	}
}

func fixtureOpenRoutingAndMethodCases() []fixtureCase {
	return []fixtureCase{
		// 404, 405, preflight and the other methods
		{fixture: "notfound_root.txt", method: http.MethodGet, path: "/"},
		{fixture: "notfound_unknown.txt", method: http.MethodGet, path: nope},
		{
			fixture: "notfound_post_unknown.txt",
			method:  http.MethodPost,
			path:    "/v1/nope",
			body:    `{}`,
			headers: jsonHeaders(),
		},
		{fixture: "notfound_prefix_only.txt", method: http.MethodPost, path: "/v1", body: `{}`, headers: jsonHeaders()},
		{
			fixture: "notfound_prefix_slash.txt",
			method:  http.MethodPost,
			path:    "/v1/",
			body:    `{}`,
			headers: jsonHeaders(),
		},
		{fixture: "notfound_swagger_dir.txt", method: http.MethodGet, path: "/swagger"},
		{fixture: "swagger_missing_file.txt", method: http.MethodGet, path: "/swagger/nope.css"},
		{
			fixture: "trailing_slash_allflags.txt",
			method:  http.MethodPost,
			path:    "/v1/allflags/",
			body:    flagBody,
			headers: jsonHeaders(),
		},
		{fixture: "trailing_slash_health.txt", method: http.MethodGet, path: healthSlash},
		{
			fixture: "double_slash_allflags.txt",
			method:  http.MethodPost,
			path:    "//v1/allflags",
			body:    flagBody,
			headers: jsonHeaders(),
		},
		{
			fixture: "dot_segment_allflags.txt",
			method:  http.MethodPost,
			path:    "/v1/./allflags",
			body:    flagBody,
			headers: jsonHeaders(),
		},
		{
			fixture: "dotdot_segment_allflags.txt",
			method:  http.MethodPost,
			path:    "/v1/x/../allflags",
			body:    flagBody,
			headers: jsonHeaders(),
		},
		{
			fixture: "case_sensitive_path.txt",
			method:  http.MethodPost,
			path:    "/V1/allflags",
			body:    flagBody,
			headers: jsonHeaders(),
		},
		{
			fixture: "escaped_path_allflags.txt",
			method:  http.MethodPost,
			path:    "/v1/all%66lags",
			body:    flagBody,
			headers: jsonHeaders(),
		},
		{
			fixture: "escaped_slash_prefix.txt",
			method:  http.MethodPost,
			path:    "/v1%2Fallflags",
			body:    flagBody,
			headers: jsonHeaders(),
		},
		{
			fixture: "query_string_allflags.txt",
			method:  http.MethodPost,
			path:    "/v1/allflags?x=1",
			body:    flagBody,
			headers: jsonHeaders(),
		},
		{fixture: "method_get_allflags.txt", method: http.MethodGet, path: v1Allflags},
		{
			fixture: "method_put_allflags.txt",
			method:  http.MethodPut,
			path:    v1Allflags,
			body:    flagBody,
			headers: jsonHeaders(),
		},
		{fixture: "method_delete_health.txt", method: http.MethodDelete, path: healthPath},
		{
			fixture: "method_post_flag_change.txt",
			method:  http.MethodPost,
			path:    v1FlagChange,
			body:    `{}`,
			headers: jsonHeaders(),
		},
		{fixture: "method_get_ofrep_bulk.txt", method: http.MethodGet, path: fixtures.OFREPEvaluateFlagsPath},
		{fixture: "method_get_ofrep_eval.txt", method: http.MethodGet, path: ofrepEvaluateTestFlag},
		{fixture: "method_get_admin_refresh.txt", method: http.MethodGet, path: adminV1Retriever},
		{fixture: "method_post_swagger.txt", method: http.MethodPost, path: swaggerIndexHTML},
		{fixture: "method_post_manifest.txt", method: http.MethodPost, path: openfeatureV0Manifest},
		{fixture: "method_post_ws.txt", method: http.MethodPost, path: streamV1Ws},
		{fixture: "head_health.txt", method: http.MethodHead, path: healthPath},
		{fixture: "head_flag_change.txt", method: http.MethodHead, path: v1FlagChange},
		{fixture: "head_allflags.txt", method: http.MethodHead, path: v1Allflags},
		{fixture: "head_notfound.txt", method: http.MethodHead, path: nope},
		{fixture: "options_no_origin.txt", method: http.MethodOptions, path: v1Allflags},
		{
			fixture: "options_preflight.txt", method: http.MethodOptions, path: v1Allflags,
			headers: map[string]string{
				protocol.HeaderOrigin:       httpsExampleCom,
				accessControlRequestMethod:  http.MethodPost,
				accessControlRequestHeaders: contentTypeAuthorization,
			},
		},
		{
			fixture: "options_preflight_unknown_path.txt", method: http.MethodOptions, path: nope,
			headers: map[string]string{
				protocol.HeaderOrigin: httpsExampleCom, accessControlRequestMethod: http.MethodGet,
			},
		},
		{
			fixture: "cors_simple.txt", method: http.MethodGet, path: healthPath,
			headers: map[string]string{protocol.HeaderOrigin: httpsExampleCom},
		},
		{fixture: "options_health_no_origin.txt", method: http.MethodOptions, path: healthPath},
		{
			fixture: "options_health_preflight.txt", method: http.MethodOptions, path: healthPath,
			headers: map[string]string{
				protocol.HeaderOrigin: httpsExampleCom, accessControlRequestMethod: http.MethodGet,
			},
		},
		{
			fixture: "options_health_origin_only.txt", method: http.MethodOptions, path: healthPath,
			headers: map[string]string{protocol.HeaderOrigin: httpsExampleCom},
		},
		{
			fixture: "options_swagger_preflight.txt", method: http.MethodOptions, path: swaggerIndexHTML,
			headers: map[string]string{
				protocol.HeaderOrigin: httpsExampleCom, accessControlRequestMethod: http.MethodGet,
				accessControlRequestHeaders: "x-api-key",
			},
		},
		{fixture: "head_info.txt", method: http.MethodHead, path: info},
		{fixture: "head_manifest.txt", method: http.MethodHead, path: openfeatureV0Manifest},
		{fixture: "info_trailing_slash.txt", method: http.MethodGet, path: "/info/"},
		{fixture: "metrics_post.txt", method: http.MethodPost, path: metricsPath},
		{
			fixture: "cors_simple_error.txt", method: http.MethodGet, path: nope,
			headers: map[string]string{protocol.HeaderOrigin: httpsExampleCom},
		},
		{fixture: "trace_method.txt", method: http.MethodTrace, path: healthPath},
		{fixture: "connect_method.txt", method: http.MethodConnect, path: healthPath},
		{fixture: "patch_allflags.txt", method: http.MethodPatch, path: v1Allflags, body: `{}`, headers: jsonHeaders()},
		{fixture: "pprof_disabled.txt", method: http.MethodGet, path: debugPprof},
	}
}

// fixtureAuthCases are served by a relay proxy with an evaluation key and an admin key.
func fixtureAuthCases() []fixtureCase {
	bearer := func(k string) map[string]string {
		return map[string]string{
			protocol.HeaderAuthorization: protocol.BearerPrefix + k,
			protocol.HeaderContentType:   protocol.MIMEApplicationJSON,
		}
	}
	apiKey := func(k string) map[string]string {
		return map[string]string{"X-API-Key": k, protocol.HeaderContentType: protocol.MIMEApplicationJSON}
	}

	return []fixtureCase{
		{
			fixture: "allflags_no_key.txt",
			method:  http.MethodPost,
			path:    v1Allflags,
			body:    flagBody,
			headers: jsonHeaders(),
		},
		{
			fixture: "allflags_bearer_ok.txt",
			method:  http.MethodPost,
			path:    v1Allflags,
			body:    flagBody,
			headers: bearer(fixtureEvalKey),
		},
		{
			fixture: "allflags_bearer_lower.txt",
			method:  http.MethodPost,
			path:    v1Allflags,
			body:    flagBody,
			headers: map[string]string{
				protocol.HeaderAuthorization: "bearer " + fixtureEvalKey,
				protocol.HeaderContentType:   protocol.MIMEApplicationJSON,
			},
		},
		{
			fixture: "allflags_bearer_bad.txt",
			method:  http.MethodPost,
			path:    v1Allflags,
			body:    flagBody,
			headers: bearer(fixtures.PlaceholderZzz),
		},
		{
			fixture: "allflags_basic_scheme.txt",
			method:  http.MethodPost,
			path:    v1Allflags,
			body:    flagBody,
			headers: map[string]string{
				protocol.HeaderAuthorization: "Basic abc",
				protocol.HeaderContentType:   protocol.MIMEApplicationJSON,
			},
		},
		{
			fixture: "allflags_raw_authorization.txt",
			method:  http.MethodPost,
			path:    v1Allflags,
			body:    flagBody,
			headers: map[string]string{
				protocol.HeaderAuthorization: fixtureEvalKey,
				protocol.HeaderContentType:   protocol.MIMEApplicationJSON,
			},
		},
		{
			fixture: "allflags_bearer_empty.txt",
			method:  http.MethodPost,
			path:    v1Allflags,
			body:    flagBody,
			headers: map[string]string{
				protocol.HeaderAuthorization: protocol.BearerPrefix,
				protocol.HeaderContentType:   protocol.MIMEApplicationJSON,
			},
		},
		{
			fixture: "allflags_xapikey_ok.txt",
			method:  http.MethodPost,
			path:    v1Allflags,
			body:    flagBody,
			headers: apiKey(fixtureEvalKey),
		},
		{
			fixture: "allflags_xapikey_bad.txt",
			method:  http.MethodPost,
			path:    v1Allflags,
			body:    flagBody,
			headers: apiKey(fixtures.PlaceholderZzz),
		},
		{
			fixture: "allflags_xapikey_bad_bearer_ok.txt", method: http.MethodPost, path: v1Allflags, body: flagBody,
			headers: map[string]string{
				"X-API-Key":                  fixtures.PlaceholderZzz,
				protocol.HeaderAuthorization: protocol.BearerPrefix + fixtureEvalKey,
				protocol.HeaderContentType:   protocol.MIMEApplicationJSON,
			},
		},
		{
			fixture: "allflags_admin_key.txt",
			method:  http.MethodPost,
			path:    v1Allflags,
			body:    flagBody,
			headers: bearer(fixtureAdminKey),
		},
		{
			fixture: "eval_no_key.txt",
			method:  http.MethodPost,
			path:    v1FeatureTest,
			body:    flagBody,
			headers: jsonHeaders(),
		},
		{
			fixture: "eval_ok_bearer.txt", method: http.MethodPost, path: v1FeatureTest, body: flagBody,
			headers: bearer(fixtureEvalKey),
		},
		{
			fixture: "collector_no_key.txt",
			method:  http.MethodPost,
			path:    v1DataCollector,
			body:    emptyEventsBody,
			headers: jsonHeaders(),
		},
		{fixture: "flag_change_no_key.txt", method: http.MethodGet, path: v1FlagChange},
		{fixture: "flag_change_ok.txt", method: http.MethodGet, path: v1FlagChange, headers: bearer(fixtureEvalKey)},
		{
			fixture: "configuration_no_key.txt",
			method:  http.MethodPost,
			path:    v1FlagConfiguration,
			headers: jsonHeaders(),
		},
		{
			fixture: "ofrep_bulk_no_key.txt",
			method:  http.MethodPost,
			path:    fixtures.OFREPEvaluateFlagsPath,
			body:    contextTargetingKeyUserOne,
			headers: jsonHeaders(),
		},
		{
			fixture: "ofrep_bulk_ok.txt",
			method:  http.MethodPost,
			path:    fixtures.OFREPEvaluateFlagsPath,
			body:    contextTargetingKeyUserOne,
			headers: bearer(fixtureEvalKey),
		},
		{
			fixture:    "ofrep_bulk_304.txt",
			method:     http.MethodPost,
			path:       fixtures.OFREPEvaluateFlagsPath,
			body:       contextTargetingKeyUserOne,
			headers:    bearer(fixtureEvalKey),
			followETag: true,
		},
		{
			fixture: "ofrep_eval_no_key.txt",
			method:  http.MethodPost,
			path:    ofrepEvaluateTestFlag,
			body:    contextTargetingKeyUserOne,
			headers: jsonHeaders(),
		},
		{
			fixture: "ofrep_eval_ok.txt",
			method:  http.MethodPost,
			path:    ofrepEvaluateTestFlag,
			body:    contextTargetingKeyUserOne,
			headers: bearer(fixtureEvalKey),
		},
		{fixture: "manifest_no_key.txt", method: http.MethodGet, path: openfeatureV0Manifest},
		{
			fixture: "manifest_ok.txt",
			method:  http.MethodGet,
			path:    openfeatureV0Manifest,
			headers: bearer(fixtureEvalKey),
		},
		{
			fixture: "admin_refresh_eval_key.txt",
			method:  http.MethodPost,
			path:    adminV1Retriever,
			headers: bearer(fixtureEvalKey),
		},
		{
			fixture: "admin_refresh_ok.txt",
			method:  http.MethodPost,
			path:    adminV1Retriever,
			headers: bearer(fixtureAdminKey),
		},
		{
			fixture: "admin_validate_ok.txt",
			method:  http.MethodPost,
			path:    adminV1Flags,
			headers: bearer(
				fixtureAdminKey,
			),
			body: `{"f":{"variations":{"a":1,"b":2},"defaultRule":{"variation":"a"}}}`,
		},
		{
			fixture: "admin_validate_invalid_flag.txt", method: http.MethodPost, path: adminV1Flags,
			headers: bearer(fixtureAdminKey), body: `{"f":{"variations":{"a":1},"defaultRule":{"variation":"zzz"}}}`,
		},
		{
			fixture: "admin_validate_unparsable.txt", method: http.MethodPost, path: adminV1Flags,
			headers: bearer(fixtureAdminKey), body: `{`,
		},
		{
			fixture: "admin_validate_yaml.txt",
			method:  http.MethodPost,
			path:    adminV1Flags,
			headers: map[string]string{
				protocol.HeaderAuthorization: protocol.BearerPrefix + fixtureAdminKey,
				protocol.HeaderContentType:   "application/yaml",
			},
			body: "f:\n  variations:\n    a: 1\n    b: 2\n  defaultRule:\n    variation: a\n",
		},
		{
			fixture: "admin_validate_toml.txt",
			method:  http.MethodPost,
			path:    adminV1Flags,
			headers: map[string]string{
				protocol.HeaderAuthorization: protocol.BearerPrefix + fixtureAdminKey,
				protocol.HeaderContentType:   "application/toml",
			},
			body: "[f]\n[f.variations]\na = 1\nb = 2\n[f.defaultRule]\nvariation = \"a\"\n",
		},
		{
			fixture: "admin_validate_wrong_ct.txt",
			method:  http.MethodPost,
			path:    adminV1Flags,
			headers: map[string]string{
				protocol.HeaderAuthorization: protocol.BearerPrefix + fixtureAdminKey,
				protocol.HeaderContentType:   textPlain,
			},
			body: `{}`,
		},
		{
			fixture: "admin_validate_no_ct.txt",
			method:  http.MethodPost,
			path:    adminV1Flags,
			headers: map[string]string{
				protocol.HeaderAuthorization: protocol.BearerPrefix + fixtureAdminKey,
			},
			body: `{}`,
		},
		{
			fixture: "admin_validate_too_large.txt", method: http.MethodPost, path: adminV1Flags,
			headers: bearer(fixtureAdminKey), body: `{"f":"` + strings.Repeat("a", 2<<20) + `"}`,
		},
		{fixture: "ws_no_key.txt", method: http.MethodGet, path: streamV1Ws},
		{fixture: "ws_bad_key.txt", method: http.MethodGet, path: "/stream/v1/ws/flag/change?apiKey=zzz"},
		{
			fixture: "ws_ok_key_no_upgrade.txt",
			method:  http.MethodGet,
			path:    "/stream/v1/ws/flag/change?apiKey=" + fixtureEvalKey,
		},
		{fixture: "ws_legacy_no_key.txt", method: http.MethodGet, path: fixtures.WebsocketFlagChangePath},
		{fixture: "sse_no_key.txt", method: http.MethodGet, path: streamV1Sse},
		{
			fixture:     "sse_ok_key.txt",
			method:      http.MethodGet,
			path:        "/stream/v1/sse/flag/change?apiKey=" + fixtureEvalKey,
			headersOnly: true,
		},
		{fixture: "health_no_key.txt", method: http.MethodGet, path: healthPath},
		{fixture: "info_no_key.txt", method: http.MethodGet, path: info},
		{fixture: "metrics_no_key.txt", method: http.MethodGet, path: metricsPath, noBody: true},
		{fixture: "notfound_no_key.txt", method: http.MethodGet, path: nope},
		{fixture: "method_get_allflags_no_key.txt", method: http.MethodGet, path: v1Allflags},
	}
}

// TestServer_Fixtures checks every route and every request that no route serves against the fixture files, for each
// configuration of the relay proxy: the files in testdata/fixtures/<configuration>, the series of the HTTP metrics in
// testdata/fixtures/metrics.
func TestServer_Fixtures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		configure func(*testConf)
		name      string
		cases     []fixtureCase
		series    bool
	}{
		{
			name:      "open",
			configure: func(c *testConf) { c.settings.Swagger = true },
			cases:     fixtureOpenCases(),
		},
		{
			name: "auth",
			configure: func(c *testConf) {
				c.keys = relaymock.Keys{Evaluation: []string{fixtureEvalKey}, Admin: []string{fixtureAdminKey}}
			},
			cases: fixtureAuthCases(),
		},
		{
			name:      "noversion",
			configure: func(c *testConf) { c.settings.DisableVersionHeader = true },
			cases: []fixtureCase{
				{fixture: "health.txt", method: http.MethodGet, path: healthPath},
				{fixture: "notfound.txt", method: http.MethodGet, path: nope},
			},
		},
		{name: metricsName, configure: func(*testConf) {}, series: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			conf := testConfig(t)
			conf.settings.Version = fixtureVersion
			tt.configure(conf)

			if tt.series {
				checkMetricSeries(t, conf, startFixtureServer(t, conf))

				return
			}

			runFixtureCases(t, conf, tt.name, tt.cases)
		})
	}
}

// runFixtureCases starts a relay proxy and checks the response to every case against its fixture file.
func runFixtureCases(t *testing.T, conf *testConf, variant string, cases []fixtureCase) {
	t.Helper()
	baseURL := startFixtureServer(t, conf)
	t.Run("cases", func(t *testing.T) {
		t.Parallel()

		for _, tt := range cases {
			t.Run(tt.fixture, func(t *testing.T) {
				t.Parallel()

				fixture.Assert(t, fixturesFS, path.Join(variant, tt.fixture),
					recordFixture(t, conf.serverURL(baseURL, tt.path), &tt))
			})
		}
	})
}

// startFixtureServer is startTestServer with the streaming services, so that the stream routes serve.
func startFixtureServer(t *testing.T, conf *testConf, opts ...api.Option) string {
	t.Helper()

	return startWrappedServer(t, conf, func(ln net.Listener) net.Listener { return ln }, opts...)
}

// startWrappedServer is startFixtureServer with the listener of the server wrapped by wrap: a test can watch what the
// server does to its connections.
func startWrappedServer(
	t *testing.T, conf *testConf, wrap func(net.Listener) net.Listener, opts ...api.Option,
) string {
	t.Helper()

	return startStreamingServer(t, conf, wrap, nil, opts...)
}

// startStreamingServer is startWrappedServer with options for the SSE broker, and with the flags of conf when it has
// some.
func startStreamingServer(
	t *testing.T, conf *testConf, wrap func(net.Listener) net.Listener, sseOpts []stream.Option, opts ...api.Option,
) string {
	t.Helper()
	listener, port := testhelpers.ListenLocal(t)
	listener = wrap(listener)
	conf.settings.Port = port
	opsListener, opsPort := testhelpers.ListenLocal(t)
	conf.settings.MonitoringPort = opsPort
	conf.opsURL = fmt.Sprintf(httpLocalhostD, opsPort)

	opts = append([]api.Option{api.WithMonitoringListener(opsListener)}, opts...)
	log := newTestLogger(t)

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	wsService := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
	sseService := stream.NewSSEBroker(sseOpts...)

	if conf.flags == nil {
		conf.flags = newDefaultFlags(t, nil)
	}

	srv := newTestServer(t, conf, &service.Services{
		WebsocketService: wsService,
		SSEService:       sseService,
		Metrics:          metrics,
	}, log.Slog, append([]api.Option{api.WithListener(listener)}, opts...)...)
	go func() { srv.StartWithContext(context.Background()) }()

	t.Cleanup(func() { srv.Stop(context.Background()) })
	// cleanups run last in, first out: the streams end first, so the graceful shutdown has nothing to wait for.
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = wsService.Close(context.Background()) })
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = sseService.Close(context.Background()) })

	baseURL := fmt.Sprintf(httpLocalhostD, port)
	// both listeners are bound and open: a request to the main one waits in its backlog until it serves. Waiting on
	// the ops listener only keeps the probe out of the series of the main port.
	waitForServer(t, conf.opsURL)

	return baseURL
}

// fixtureHeaders are the response headers that are part of the contract.
func fixtureHeaders() []string {
	return []string{
		"Access-Control-Allow-Headers",
		"Access-Control-Allow-Methods",
		accessControlAllowOrigin,
		"Access-Control-Expose-Headers",
		"Allow",
		"Cache-Control",
		protocol.HeaderContentType,
		"Deprecation",
		"Etag",
		"Last-Modified",
		"Link",
		"Location",
		vary,
		xGofeatureflagVersion,
		"X-Manifest-Capabilities",
		"X-Semaphore-Version",
		"X-Content-Type-Options",
	}
}

func recordFixture(t *testing.T, baseURL string, tt *fixtureCase) string {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	client := testclient.New(t)
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	doReq := func(extra map[string]string) *http.Response {
		var body io.Reader
		if tt.body != "" {
			body = strings.NewReader(tt.body)
		}

		req, err := http.NewRequestWithContext(ctx, tt.method, baseURL+tt.path, body)
		require.NoError(t, err)

		for k, v := range tt.headers {
			req.Header.Set(k, v)
		}

		for k, v := range extra {
			req.Header.Set(k, v)
		}

		resp, err := client.Do(req)
		require.NoError(t, err)

		return resp
	}

	resp := doReq(nil)
	if tt.followETag {
		etag := resp.Header.Get("ETag")
		//nolint:errcheck // drains response body for connection reuse in test
		_, _ = io.Copy(io.Discard, resp.Body)
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = resp.Body.Close()

		require.NotEmpty(t, etag, "the first response has no ETag")
		resp = doReq(map[string]string{protocol.HeaderIfNoneMatch: etag})
	}
	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = resp.Body.Close() }()

	var buf strings.Builder
	fmt.Fprintf(&buf, "status: %d\n", resp.StatusCode)

	for _, h := range fixtureHeaders() {
		if vals := resp.Header.Values(h); len(vals) > 0 {
			fmt.Fprintf(&buf, "%s: %s\n", h, strings.Join(vals, " | "))
		}
	}

	_, _ = buf.WriteString("---\n")

	switch {
	case tt.headersOnly:
		_, _ = buf.WriteString("(stream, body not recorded)\n")
	case tt.noBody:
		//nolint:errcheck // drains response body for connection reuse in test
		_, _ = io.Copy(io.Discard, resp.Body)

		_, _ = buf.WriteString(bodyNotRecordedN)
	case strings.HasPrefix(tt.fixture, "swagger_"):
		// the document changes with the swagger library, status and content type are what is pinned.
		//nolint:errcheck // drains response body for connection reuse in test
		_, _ = io.Copy(io.Discard, resp.Body)

		_, _ = buf.WriteString(bodyNotRecordedN)
	case strings.HasPrefix(tt.path, debugPprof) && resp.StatusCode == http.StatusOK:
		//nolint:errcheck // drains response body for connection reuse in test
		_, _ = io.Copy(io.Discard, resp.Body)

		_, _ = buf.WriteString(bodyNotRecordedN)
	default:
		b, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		fmt.Fprintf(&buf, "%q\n", string(b))
	}

	return buf.String()
}

// checkMetricSeries pins the series of the HTTP metrics after a fixed sequence of requests: the names, the labels
// and the value of the url label (the route, not the path) are what the dashboards depend on.
func checkMetricSeries(t *testing.T, conf *testConf, baseURL string) {
	t.Helper()

	requests := []fixtureCase{
		{method: http.MethodGet, path: healthPath},
		{method: http.MethodPost, path: v1Allflags, body: flagBody, headers: jsonHeaders()},
		{method: http.MethodPost, path: v1FeatureTest, body: flagBody, headers: jsonHeaders()},
		{method: http.MethodPost, path: v1FeatureTest, body: flagBody, headers: jsonHeaders()},
		{
			method:  http.MethodPost,
			path:    ofrepEvaluateTestFlag,
			body:    contextTargetingKeyUserOne,
			headers: jsonHeaders(),
		},
		{method: http.MethodPost, path: ofrepEvaluateNope, body: contextTargetingKeyUserOne, headers: jsonHeaders()},
		{method: http.MethodGet, path: nope},
		{method: http.MethodGet, path: v1Allflags},
		{method: http.MethodDelete, path: healthPath},
		{method: http.MethodGet, path: v1FlagChange},
		{method: http.MethodHead, path: healthPath},
		// a preflight is answered by the CORS middleware, before any route: it is counted as an unmatched request
		{method: http.MethodOptions, path: v1Allflags, headers: preflightHeaders()},
	}
	for _, r := range requests {
		_ = recordFixture(t, conf.serverURL(baseURL, r.path), &r)
	}

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, conf.opsURL+metricsPath, http.NoBody)
	require.NoError(t, err)
	resp, err := testclient.New(t).Do(req)
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = resp.Body.Close() }()

	var lines []string

	scanner := bufio.NewScanner(resp.Body)
	hostLabel := regexp.MustCompile(`host="[^"]*"`)

	for scanner.Scan() {
		line := scanner.Text()

		keep := strings.HasPrefix(line, "# TYPE semaphore_") ||
			strings.HasPrefix(line, "semaphore_requests_total{") ||
			strings.HasPrefix(line, "semaphore_request_duration_seconds_count{") ||
			strings.HasPrefix(line, "semaphore_request_size_bytes_count{") ||
			strings.HasPrefix(line, "semaphore_response_size_bytes_count{")
		if keep {
			lines = append(lines, hostLabel.ReplaceAllString(line, `host="HOST"`))
		}
	}

	require.NoError(t, scanner.Err())
	slices.Sort(lines)

	got := strings.Join(lines, "\n") + "\n"

	fixture.Assert(t, fixturesFS, path.Join(metricsName, "http_series.txt"), got)
}

// preflightHeaders are the headers of a CORS preflight request of a browser.
func preflightHeaders() map[string]string {
	return map[string]string{protocol.HeaderOrigin: appOrigin, "Access-Control-Request-Method": http.MethodPost}
}
