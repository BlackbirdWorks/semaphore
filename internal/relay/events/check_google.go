package events

import (
	"errors"
	"net/http"
	"slices"

	"cloud.google.com/go/storage"
	"google.golang.org/api/googleapi"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
)

// googleFailure classifies the error of a call of a Google API, over HTTP or gRPC. Only a refusal of the permission
// of the identity is [connectcheck.ClassPermission]: a disabled API, a closed billing account or a quota is not.
func googleFailure(err error) error {
	if err == nil {
		return nil
	}

	if errors.Is(err, storage.ErrBucketNotExist) {
		return failure(connectcheck.ClassNotFound, err)
	}

	api, ok := errors.AsType[*googleapi.Error](err)
	if !ok {
		return grpcFailure(err)
	}

	reason := ""
	if len(api.Errors) > 0 {
		reason = api.Errors[0].Reason
	}

	switch {
	case api.Code != http.StatusForbidden:
		return failure(statusClass(api.Code, err), err)
	case slices.Contains([]string{"forbidden", "accessDenied", "insufficientPermissions"}, reason):
		return failure(connectcheck.ClassPermission, err)
	}

	return refusal(connectcheck.ClassOther, reason, err)
}

func grpcFailure(err error) error {
	code := status.Code(err)
	if code == codes.PermissionDenied {
		if reason := errorInfoReason(err); reason != "" && reason != "IAM_PERMISSION_DENIED" {
			return refusal(connectcheck.ClassOther, reason, err)
		}

		return failure(connectcheck.ClassPermission, err)
	}

	if code == codes.Unauthenticated {
		return failure(connectcheck.ClassAuth, err)
	}

	if code == codes.NotFound {
		return failure(connectcheck.ClassNotFound, err)
	}

	if code == codes.DeadlineExceeded {
		return failure(connectcheck.ClassTimeout, err)
	}

	return failure(connectcheck.Classify(err), err)
}

// errorInfoReason is the reason that a gRPC answer names, "" when it names none.
func errorInfoReason(err error) string {
	for _, detail := range status.Convert(err).Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok {
			return info.GetReason()
		}
	}

	return ""
}
