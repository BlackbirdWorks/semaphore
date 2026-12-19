package semaphore

import (
	"fmt"
	"net/http"

	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
)

// errLegacyUser is the message returned when a request still uses the removed `user` field.
const errLegacyUser = "assertRequest: the 'user' field is no longer supported, " +
	"send an 'evaluationContext' instead"

// assertRequest is the function which validates the request, if not valid a helper.HTTPError is return.
func assertRequest(u *model.AllFlagRequest) *helper.HTTPError {
	if u != nil && u.LegacyUser != nil {
		return helper.NewHTTPError(http.StatusBadRequest, errLegacyUser)
	}

	if u == nil || u.EvaluationContext == nil {
		return helper.NewHTTPError(
			http.StatusBadRequest,
			"assertRequest: impossible to find evaluationContext in request",
		)
	}

	return nil
}

func evaluationContextFromRequest(req *model.AllFlagRequest) (ffcontext.EvaluationContext, error) {
	if req == nil || req.EvaluationContext == nil {
		return ffcontext.EvaluationContext{},
			fmt.Errorf("converting the request to an evaluation context: %w", helper.NewHTTPError(
				http.StatusBadRequest,
				"evaluationContextFromRequest: impossible to convert the request, evaluationContext missing",
			))
	}

	u := req.EvaluationContext

	return evalcore.ConvertEvaluationCtxFromRequest(u.Key, u.Custom), nil
}

// stripContextDate removes the currentDateTime that the client put in the context of its request, unless the server
// allows it (see [helper.StripContextDateTime]).
func stripContextDate(allow bool, req *model.AllFlagRequest) {
	if req.EvaluationContext != nil {
		helper.StripContextDateTime(allow, req.EvaluationContext.Custom)
	}
}
