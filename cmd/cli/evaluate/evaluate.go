package evaluate

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"time"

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

// ShutdownTimeout is the longest that the command waits for the retriever to shut down, after the evaluation is done:
// a store that keeps the connection open and never answers must not hold the result back.
const ShutdownTimeout = 5 * time.Second

type evaluate struct {
	retriever     retriever.Retriever
	fileFormat    string
	flag          string
	evaluationCtx string
}

// Evaluate evaluates the flags that the retriever reads, for the evaluation context given as JSON; flag names the one
// flag to evaluate, empty for all of them.
func Evaluate(
	ctx context.Context, r retriever.Retriever, fileFormat, flag, evaluationCtx string,
) (map[string]model.RawVarResult, error) {
	return evaluate{retriever: r, fileFormat: fileFormat, flag: flag, evaluationCtx: evaluationCtx}.Evaluate(ctx)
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

	// the shutdown goes on after the command is cancelled, and ends at its own time bound
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ShutdownTimeout)
		defer cancel()

		goff.CloseWithContext(closeCtx)
	}()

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
		Name:                            &flagset,
		PollingInterval:                 noPolling,
		DisableNotifierOnInit:           true,
		Retriever:                       e.retriever,
		FileFormat:                      e.fileFormat,
		LeveledLogger:                   nil,
		EvaluationContextEnrichment:     nil,
		Segments:                        nil,
		SegmentProvider:                 nil,
		PersistentFlagConfigurationFile: "",
		Environment:                     "",
		Notifiers:                       nil,
		DataExporters:                   nil,
		Retrievers:                      nil,
		DataExporter: semaphore.DataExporter{
			Exporter:          nil,
			ExporterEventType: "",
			FlushInterval:     0,
			MaxEventInMemory:  0,
			MaxQueuedEvents:   0,
		},
		EventQueueSize:             0,
		ExporterCleanQueueInterval: 0,
		StartWithRetrieverError:    false,
		Offline:                    false,
		EnablePollingJitter:        false,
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

	err := json.Unmarshal([]byte(e.evaluationCtx), &ctxAsMap, jsonkit.Lenient())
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
