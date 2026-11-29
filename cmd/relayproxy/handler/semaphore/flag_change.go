package semaphore

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/api/middleware"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/helper"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
)

// ErrNoFlagChange is the failure of a flag set that keeps no hashes of its flags: the endpoint never computes them.
var ErrNoFlagChange = errors.New("the flag set keeps no hashes of its flags")

// FlagChangeAPICtrl is the controller of the endpoint to poll to know if the flags changed.
type FlagChangeAPICtrl struct {
	flagsetManager service.FlagSetResolver
	metrics        *metric.Metrics
}

// NewAPIFlagChange is the constructor of the controller of the flag change endpoint.
func NewAPIFlagChange(flagsetManager service.FlagSetResolver, metrics *metric.Metrics) *FlagChangeAPICtrl {
	return &FlagChangeAPICtrl{flagsetManager: flagsetManager, metrics: metrics}
}

// FlagChangeResponse is the response of the flag change endpoint.
type FlagChangeResponse struct {
	Flags map[string]uint32 `json:"flags"`
	Hash  uint32            `json:"hash"`
}

// FlagChangeInput is the request of the flag change endpoint.
type FlagChangeInput struct {
	Request

	IfNoneMatch string `doc:"The request will be processed only if ETag doesn't match." header:"If-None-Match"`
}

// FlagChangeOutput is the response of the flag change endpoint.
type FlagChangeOutput struct {
	Body   FlagChangeResponse
	Status int
}

// Handle is the endpoint to poll if you want to know if there is a configuration change in the flags.
func (h *FlagChangeAPICtrl) Handle(ctx context.Context, in *FlagChangeInput) (*FlagChangeOutput, error) {
	flagset, httpErr := helper.RequestFlagSet(ctx, h.flagsetManager, in.APIKey())
	if httpErr != nil {
		return nil, fmt.Errorf("getting the flag set of the flag change: %w", httpErr)
	}

	changer, ok := flagset.(service.FlagChanger)
	if !ok {
		return nil, fmt.Errorf(
			"reading the flag change: %w",
			helper.NewHTTPError(http.StatusInternalServerError, ErrNoFlagChange.Error()),
		)
	}

	// the tag of the body is known for the flag set: a request that holds it is answered with no body built
	if tagger, tags := flagset.(service.FlagChangeTagger); tags {
		tag, tagErr := tagger.FlagChangeTag()
		if tagErr == nil && middleware.Revalidate(ctx, tag) {
			return &FlagChangeOutput{Body: FlagChangeResponse{Flags: nil, Hash: 0}, Status: http.StatusNotModified}, nil
		}
	}

	flagHashes, hash, err := changer.FlagChange()
	if err != nil {
		return nil, fmt.Errorf(
			"reading the flag change: %w",
			helper.NewHTTPError(http.StatusInternalServerError, err.Error()),
		)
	}

	return &FlagChangeOutput{Body: FlagChangeResponse{Hash: hash, Flags: flagHashes}, Status: http.StatusOK}, nil
}
