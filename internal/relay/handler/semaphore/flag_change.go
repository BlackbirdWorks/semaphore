package semaphore

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/blackbirdworks/huma-middleware/middleware/etag"

	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
)

// ErrNoFlagChange is the failure of a flag set that keeps no hashes of its flags: the endpoint never computes them.
var ErrNoFlagChange = errors.New("the flag set keeps no hashes of its flags")

// FlagChangeAPICtrl is the controller of the endpoint to poll to know if the flags changed.
type FlagChangeAPICtrl struct {
	flagsetManager service.FlagSetResolver
}

// FlagChangeResponse is the response of the flag change endpoint.
type FlagChangeResponse struct {
	Flags map[string]uint32 `json:"flags"`
	// stored is the encoded body of the flag set, the bytes that Flags and Hash encode to; empty when the response is
	// encoded from them.
	stored []byte
	Hash   uint32 `json:"hash"`
}

// IfNoneMatchHeader is the conditional header of an endpoint that answers 304: it only documents the header, the tag
// is compared by the etag middleware.
type IfNoneMatchHeader struct {
	IfNoneMatch string `doc:"The request will be processed only if ETag doesn't match." header:"If-None-Match"`
}

// FlagChangeInput is the request of the flag change endpoint.
type FlagChangeInput struct {
	IfNoneMatchHeader
	Request
}

// FlagChangeOutput is the response of the flag change endpoint.
type FlagChangeOutput struct {
	Body   FlagChangeResponse
	Status int
}

// NewAPIFlagChange is the constructor of the controller of the flag change endpoint.
func NewAPIFlagChange(flagsetManager service.FlagSetResolver) *FlagChangeAPICtrl {
	return &FlagChangeAPICtrl{flagsetManager: flagsetManager}
}

// StoredJSON returns the encoded body that the flag set keeps, or nil.
func (r FlagChangeResponse) StoredJSON() []byte { return r.stored }

// Handle is the endpoint to poll if you want to know if there is a configuration change in the flags.
func (h *FlagChangeAPICtrl) Handle(ctx context.Context, in *FlagChangeInput) (*FlagChangeOutput, error) {
	flagset, httpErr := helper.AuthenticatedFlagSet(h.flagsetManager, in.APIKey(), in.KeySource())
	if httpErr != nil {
		return nil, fmt.Errorf("getting the flag set of the flag change: %w", httpErr)
	}

	caps := flagset.Capabilities()

	changer := caps.Changes
	if changer == nil {
		return nil, fmt.Errorf(
			"reading the flag change: %w",
			helper.NewHTTPError(http.StatusInternalServerError, ErrNoFlagChange.Error()),
		)
	}

	// the tag of the body is known for the flag set: a request that holds it is answered with no body built
	if tagger := caps.ChangeTags; tagger != nil {
		tag, tagErr := tagger.FlagChangeTag()
		if tagErr == nil && etag.Revalidate(ctx, tag) {
			return &FlagChangeOutput{
				Body:   FlagChangeResponse{Flags: nil, Hash: 0, stored: nil},
				Status: http.StatusNotModified,
			}, nil
		}
	}

	// the body is encoded once for the flag set: the request sends the bytes its tag was made from
	if bodier := caps.ChangeBodies; bodier != nil {
		body, bodyErr := bodier.FlagChangeBody()
		if bodyErr != nil {
			return nil, fmt.Errorf(
				"reading the flag change: %w",
				helper.WrapHTTPError(http.StatusInternalServerError, bodyErr),
			)
		}

		stored := FlagChangeResponse{Flags: nil, Hash: 0, stored: body}

		return &FlagChangeOutput{Body: stored, Status: http.StatusOK}, nil
	}

	flagHashes, hash, err := changer.FlagChange()
	if err != nil {
		return nil, fmt.Errorf(
			"reading the flag change: %w",
			helper.WrapHTTPError(http.StatusInternalServerError, err),
		)
	}

	encoded := FlagChangeResponse{Hash: hash, Flags: flagHashes, stored: nil}

	return &FlagChangeOutput{Body: encoded, Status: http.StatusOK}, nil
}
