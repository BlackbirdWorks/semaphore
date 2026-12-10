package semaphore_test

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/blackbirdworks/semaphore/internal/testsecret"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	controller "github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/testdata/mock"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

const (
	badRequest                    = "Bad Request"
	tenDigitsPattern              = `\d{10}`
	fixedTimestamp                = "1652273630"
	handlerShouldReturnAn         = "handler should return an error"
	impossibleTheExpectedWantBody = "Impossible the expected wantBody file %s"
	invalidHTTPCode               = "Invalid HTTP Code"
	invalidJSONFormat             = "Invalid json format"
	invalidResponseWantBody       = "Invalid response wantBody"
	requestWantBodyFileMissing    = "request wantBody file missing %s"
	validFlag                     = "valid flag"
)

const testdataDir = "../../testdata/semaphore"

func Test_all_flag_Handler_DefaultMode(t *testing.T) {
	t.Parallel()

	type want struct {
		bodyFile   string
		errorMsg   string
		httpCode   int
		errorCode  int
		handlerErr bool
	}

	type args struct {
		bodyFile            string
		configFlagsLocation string
	}

	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: validFlag,
			args: args{
				bodyFile:            testdataDir + "/all_flags/valid_request.json",
				configFlagsLocation: configFlagsLocation,
			},
			want: want{
				httpCode: http.StatusOK,
				bodyFile: testdataDir + "/all_flags/valid_response.json",
			},
		},
		{
			name: invalidJSONFormat,
			args: args{
				bodyFile:            testdataDir + "/all_flags/invalid_json_request.json",
				configFlagsLocation: configFlagsLocation,
			},
			want: want{
				handlerErr: true,
				errorMsg:   badRequest,
				errorCode:  http.StatusBadRequest,
			},
		},
		{
			name: "No user key in payload - should try to evaluate flags individually",
			// the API should return targeting key missing for all flags that require bucketing
			// and it should also perform all the static evaluations for non-bucketing flags
			args: args{
				bodyFile:            testdataDir + "/all_flags/no_user_key_request.json",
				configFlagsLocation: configFlagsLocation,
			},
			want: want{
				handlerErr: false,
				httpCode:   http.StatusOK,
				bodyFile:   testdataDir + "/all_flags/no_user_key_response_updated.json",
			},
		},
		{
			name: "specify flags in evaluation context",
			args: args{
				bodyFile:            testdataDir + "/all_flags/valid_request_specify_flags.json",
				configFlagsLocation: configFlagsLocation,
			},
			want: want{
				httpCode: http.StatusOK,
				bodyFile: testdataDir + "/all_flags/valid_response_specify_flags.json",
			},
		},
		{
			name: "legacy user field is rejected and points to evaluationContext",
			args: args{
				bodyFile:            testdataDir + "/all_flags/legacy_user_request.json",
				configFlagsLocation: configFlagsLocation,
			},
			want: want{
				handlerErr: true,
				errorMsg: "assertRequest: the 'user' field is no longer supported, " +
					"send an 'evaluationContext' instead",
				errorCode: http.StatusBadRequest,
			},
		},
		{
			name: "evaluation context without custom field should not crash",
			args: args{
				bodyFile:            testdataDir + "/all_flags/invalid_evaluation_context_request.json",
				configFlagsLocation: configFlagsLocation,
			},
			want: want{
				httpCode: http.StatusOK,
				bodyFile: testdataDir + "/all_flags/invalid_evaluation_context_response.json",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := mock.LogExporter(mock.FileConfig(tt.args.configFlagsLocation))
			flagsetManager := mock.NewDefault(t, &cfg)

			ctrl := controller.NewAllFlags(flagsetManager, &metric.Metrics{})
			rec := httptest.NewRecorder()

			// read wantBody request file
			var bodyReq io.Reader

			if tt.args.bodyFile != "" {
				bodyReqContent, readFileErr := os.ReadFile(tt.args.bodyFile)
				require.NoError(t, readFileErr, requestWantBodyFileMissing, tt.args.bodyFile)

				bodyReq = strings.NewReader(string(bodyReqContent))
			}

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/allflags", bodyReq)
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
			handlerErr := ctrl.Handler(rec, req)

			if tt.want.handlerErr {
				require.Error(t, handlerErr, handlerShouldReturnAn)

				he := &helper.HTTPError{}

				ok := errors.As(handlerErr, &he)
				if ok {
					assert.Equal(t, tt.want.errorCode, he.Code)
					assert.Equal(t, tt.want.errorMsg, he.Message)
				} else {
					assert.Equal(t, tt.want.errorMsg, handlerErr.Error())
				}

				return
			}

			wantBody, err := os.ReadFile(tt.want.bodyFile)

			// replace the timestamps in the response
			regex := regexp.MustCompile(tenDigitsPattern)
			replacedStr := regex.ReplaceAllString(rec.Body.String(), fixedTimestamp)

			// validate the result
			require.NoError(t, err, impossibleTheExpectedWantBody, tt.want.bodyFile)
			assert.Equal(t, tt.want.httpCode, rec.Code, invalidHTTPCode)
			assert.JSONEq(t, string(wantBody), replacedStr, invalidResponseWantBody)
		})
	}
}

func Test_all_flag_Handler_FlagsetMode(t *testing.T) {
	t.Parallel()

	const configFlagsLocation = testdataDir + configFlagsYaml

	type want struct {
		bodyFile   string
		errorMsg   string
		httpCode   int
		errorCode  int
		handlerErr bool
	}

	type args struct {
		bodyFile            string
		configFlagsLocation string
	}

	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: validFlag,
			args: args{
				bodyFile:            testdataDir + "/all_flags/valid_request.json",
				configFlagsLocation: configFlagsLocation,
			},
			want: want{
				httpCode: http.StatusOK,
				bodyFile: testdataDir + "/all_flags/valid_response.json",
			},
		},
		{
			name: invalidJSONFormat,
			args: args{
				bodyFile:            testdataDir + "/all_flags/invalid_json_request.json",
				configFlagsLocation: configFlagsLocation,
			},
			want: want{
				handlerErr: true,
				errorMsg:   badRequest,
				errorCode:  http.StatusBadRequest,
			},
		},
		{
			name: "No user key in payload - should now pass and evaluate flags individually",
			// the API should return targeting key missing for all flags that require bucketing
			// and it should also perform all the static evaluations for non-bucketing flags
			args: args{
				bodyFile:            testdataDir + "/all_flags/no_user_key_request.json",
				configFlagsLocation: configFlagsLocation,
			},
			want: want{
				handlerErr: false, // No longer fails at API validation level
				httpCode:   http.StatusOK,
				bodyFile:   testdataDir + "/all_flags/no_user_key_response_updated.json",
			},
		},
		{
			name: "specify flags in evaluation context",
			args: args{
				bodyFile:            testdataDir + "/all_flags/valid_request_specify_flags.json",
				configFlagsLocation: configFlagsLocation,
			},
			want: want{
				httpCode: http.StatusOK,
				bodyFile: testdataDir + "/all_flags/valid_response_specify_flags.json",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flagsetManager := mock.NewNamed(
				t,
				mock.Named{
					APIKeys: []string{"test-api-key"},
					Config:  mock.LogExporter(mock.FileConfig(tt.args.configFlagsLocation)),
				},
			)

			ctrl := controller.NewAllFlags(flagsetManager, &metric.Metrics{})
			rec := httptest.NewRecorder()

			// read wantBody request file
			var bodyReq io.Reader

			if tt.args.bodyFile != "" {
				bodyReqContent, readFileErr := os.ReadFile(tt.args.bodyFile)
				require.NoError(t, readFileErr, requestWantBodyFileMissing, tt.args.bodyFile)

				bodyReq = strings.NewReader(string(bodyReqContent))
			}

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/allflags", bodyReq)
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
			req.Header.Set("Authorization", "Bearer "+testsecret.Decode("dGVzdC1hcGkta2V5"))
			handlerErr := ctrl.Handler(rec, req)

			if tt.want.handlerErr {
				require.Error(t, handlerErr, handlerShouldReturnAn)

				he := &helper.HTTPError{}

				ok := errors.As(handlerErr, &he)
				if ok {
					assert.Equal(t, tt.want.errorCode, he.Code)
					assert.Equal(t, tt.want.errorMsg, he.Message)
				} else {
					assert.Equal(t, tt.want.errorMsg, handlerErr.Error())
				}

				return
			}

			wantBody, err := os.ReadFile(tt.want.bodyFile)

			// replace the timestamps in the response
			regex := regexp.MustCompile(tenDigitsPattern)
			replacedStr := regex.ReplaceAllString(rec.Body.String(), fixedTimestamp)

			// validate the result
			require.NoError(t, err, impossibleTheExpectedWantBody, tt.want.bodyFile)
			assert.Equal(t, tt.want.httpCode, rec.Code, invalidHTTPCode)
			assert.JSONEq(t, string(wantBody), replacedStr, invalidResponseWantBody)
		})
	}
}
