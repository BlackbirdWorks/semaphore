package evaluate

import (
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/model"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/stringsx"
	"github.com/blackbirdworks/semaphore/retriever"
)

const (
	// noPolling is the polling interval of the client of the command: it reads the retriever once and never again.
	noPolling = -1
)

type evaluate struct {
	retriever     retriever.Retriever
	fileFormat    string
	flag          string
	evaluationCtx string
}

// Evaluate evaluates the feature flags based on the configuration and context.
func (e evaluate) Evaluate(ctx context.Context) (map[string]model.RawVarResult, error) {
	// the evaluation context is checked before any remote read: a mistake in it costs nothing
	convertedEvaluationCtx, err := e.parseEvaluationContext()
	if err != nil {
		return nil, err
	}

	goff, err := e.initClient(ctx)
	if err != nil {
		return nil, err
	}

	defer goff.CloseWithContext(context.WithoutCancel(ctx))

	listFlags, err := e.getFlagList(ctx, goff)
	if err != nil {
		return nil, err
	}

	return e.evaluateFlags(goff, listFlags, convertedEvaluationCtx)
}

// initClient initializes the Semaphore client.
func (e evaluate) initClient(ctx context.Context) (*semaphore.Client, error) {
	flagset := stringsx.DefaultFlagSetName

	cfg := semaphore.Config{
		Name:                  &flagset,
		PollingInterval:       noPolling,
		DisableNotifierOnInit: true,
		Retriever:             e.retriever,
		FileFormat:            e.fileFormat,
	}

	goff, err := semaphore.NewWithContext(ctx, &cfg)
	if err != nil {
		return nil, fmt.Errorf("initializing the evaluation client: %w", err)
	}

	return goff, nil
}

// parseEvaluationContext parses the evaluation context from the command line arguments.
func (e evaluate) parseEvaluationContext() (ffcontext.EvaluationContext, error) {
	if e.evaluationCtx == "" {
		return ffcontext.NewEvaluationContextBuilder("").Build(), nil
	}

	var ctxAsMap map[string]any

	err := jsonv2.Unmarshal([]byte(e.evaluationCtx), &ctxAsMap, jsonkit.Lenient())
	if err != nil {
		return ffcontext.EvaluationContext{}, fmt.Errorf("parsing the evaluation context: %w", err)
	}

	targetingKey, ok := ctxAsMap["targetingKey"].(string)
	if !ok {
		targetingKey = ""
	}

	convertedEvaluationCtx := evalcore.ConvertEvaluationCtxFromRequest(targetingKey, ctxAsMap)

	return convertedEvaluationCtx, nil
}

// getFlagList gets the list of flags to evaluate.
func (e evaluate) getFlagList(ctx context.Context, goff *semaphore.Client) ([]string, error) {
	if e.flag != "" {
		return []string{e.flag}, nil
	}

	flags, err := goff.FlagsFromCacheWithContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("getting the flags of the configuration: %w", err)
	}

	listFlags := make([]string, 0, len(flags))
	for key := range flags {
		listFlags = append(listFlags, key)
	}

	return listFlags, nil
}

// evaluateFlags evaluates the flags.
func (evaluate) evaluateFlags(
	goff *semaphore.Client,
	listFlags []string,
	convertedEvaluationCtx ffcontext.Context) (map[string]model.RawVarResult, error) {
	result := make(map[string]model.RawVarResult, len(listFlags))
	for _, flag := range listFlags {
		res, err := goff.RawVariation(flag, convertedEvaluationCtx, nil)
		if err != nil {
			return nil, fmt.Errorf("evaluating the flag: %w", err)
		}

		result[flag] = res
	}

	return result, nil
}
