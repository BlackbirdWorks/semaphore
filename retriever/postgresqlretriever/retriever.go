package postgresqlretriever

import (
	"context"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/stringsx"
	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/retriever/shared"
)

const (
	configKey      = "config"
	flagNameColumn = "flag_name"
	flagsetKey     = "flagset"
)

var (
	errDatabaseConnectionPoolIs = errors.New("database connection pool is not initialized")
)

// defaultColumns returns the names of the columns when the configuration does not set them.
func defaultColumns() map[string]string {
	return map[string]string{
		flagNameColumn: flagNameColumn,
		flagsetKey:     flagsetKey,
		configKey:      configKey,
	}
}

// Retriever retrieves flag configurations from PostgreSQL.
type Retriever struct {
	Columns map[string]string
	// Pools is the registry that gives the connection pool of URI. The retrievers that must share their
	// connections (the flag sets of a relay proxy) are given the same registry; when nil, the retriever
	// creates one of its own at Init.
	Pools       *PoolRegistry
	logger      *slog.Logger
	columnNames map[string]string
	pool        *pgxpool.Pool
	flagset     *string
	URI         string
	Table       string
	status      retriever.Status
	// mu guards Pools, logger, columnNames, pool, flagset and status: Init, Shutdown and Status run beside a Retrieve.
	// It is never held across a call to the database.
	mu sync.RWMutex
}

// session is what a Retrieve reads of the retriever: a copy of the fields that Init and Shutdown write, taken at once,
// so that a Shutdown that comes meanwhile does not take the pool or the settings from under the query.
type session struct {
	logger      *slog.Logger
	pool        *pgxpool.Pool
	columnNames map[string]string
	flagset     string
}

// session returns the state of the retriever now; its pool is nil before Init and after Shutdown.
func (r *Retriever) session() session {
	r.mu.RLock()
	defer r.mu.RUnlock()

	return session{logger: r.logger, pool: r.pool, columnNames: r.columnNames, flagset: flagsetName(r.flagset)}
}

// Init connects to PostgreSQL and prepares the retriever for the flagset.
func (r *Retriever) Init(ctx context.Context, flagset *string) error {
	logger := logctx.From(ctx)
	columnNames := r.getColumnNames()

	r.mu.Lock()
	r.status = retriever.RetrieverNotReady
	r.logger = logger
	r.columnNames = columnNames
	r.flagset = flagset

	if r.Pools == nil {
		r.Pools = NewPoolRegistry()
	}

	pools, havePool := r.Pools, r.pool != nil
	r.mu.Unlock()

	if !havePool {
		logger.InfoContext(ctx, "Initializing PostgreSQL retriever")

		pool, err := pools.GetPool(ctx, r.URI)
		if err != nil {
			r.setStatus(retriever.RetrieverError)

			return err
		}

		r.mu.Lock()
		r.pool = pool
		r.mu.Unlock()
	}

	r.setStatus(retriever.RetrieverReady)

	return nil
}

func (r *Retriever) setStatus(status retriever.Status) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.status = status
}

// Status returns the current status of the retriever.
func (r *Retriever) Status() retriever.Status {
	if r == nil {
		return retriever.RetrieverNotReady
	}

	r.mu.RLock()
	defer r.mu.RUnlock()

	if r.status == "" {
		return retriever.RetrieverNotReady
	}

	return r.status
}

// Shutdown closes the database connection.
func (r *Retriever) Shutdown(ctx context.Context) error {
	r.mu.Lock()
	pools, hadPool := r.Pools, r.pool != nil
	r.pool = nil
	r.status = retriever.RetrieverNotReady
	r.mu.Unlock()

	// a query that runs meanwhile holds its own pointer: the pool closes under it with an error, never a nil
	if hadPool {
		pools.ReleasePool(ctx, r.URI)
	}

	return nil
}

// Retrieve fetches flag configuration from PostgreSQL.
func (r *Retriever) Retrieve(ctx context.Context) ([]byte, error) {
	state := r.session()
	if state.pool == nil {
		return nil, errDatabaseConnectionPoolIs
	}

	logger := state.logger

	// Build the query using the configured table and column names
	query := r.buildQuery(state)

	// Build the arguments for the query
	args := []any{}
	if state.flagset != "" {
		args = []any{state.flagset}
	}

	logger.DebugContext(ctx, "Executing PostgreSQL query")

	rows, err := state.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to execute query: %w", err)
	}
	defer rows.Close()

	// Map to store flag configurations with flag_name as key
	flagConfigs := make(map[string]jsontext.Value)

	for rows.Next() {
		var (
			flagName   string
			configData []byte
		)

		scanErr := rows.Scan(&flagName, &configData)
		if scanErr != nil {
			logger.ErrorContext(ctx, "Failed to scan row", slog.Any("error", scanErr))

			continue
		}

		// A document that every decoder reads the same is handed on as it is; any other one is rebuilt as before.
		config, unmarshalErr := shared.FlagDocument(configData, true)
		if unmarshalErr != nil {
			logger.ErrorContext(ctx, "Failed to unmarshal config data",
				slog.Any("error", unmarshalErr), slog.String("flagName", flagName))

			continue
		}

		flagConfigs[flagName] = config
	}

	// Check for any errors that occurred during row iteration
	errErr := rows.Err()
	if errErr != nil {
		return nil, fmt.Errorf("rows iteration error: %w", errErr)
	}

	// If no flags found, return empty JSON object
	if len(flagConfigs) == 0 {
		return []byte("{}"), nil
	}

	// Marshal the flag configurations to JSON
	result, err := jsonv2.Marshal(flagConfigs, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("failed to marshal flag configurations: %w", err)
	}

	logger.DebugContext(ctx, "Retrieved flags from PostgreSQL", slog.Int("count", len(flagConfigs)))

	return result, nil
}

// OutputFormat declares that this retriever always returns JSON-encoded data,
// so the manager can pick the JSON parser regardless of the global FileFormat.
func (*Retriever) OutputFormat() string {
	return "json"
}

// buildQuery constructs the SQL query and arguments based on whether a flagset is specified.
// It uses pgx.Identifier to safely quote identifiers and prevent SQL injection.
func (r *Retriever) buildQuery(state session) string {
	var query string

	flagNameCol := pgx.Identifier{state.columnNames[flagNameColumn]}.Sanitize()
	configCol := pgx.Identifier{state.columnNames[configKey]}.Sanitize()
	tableCol := pgx.Identifier{r.Table}.Sanitize()
	flagsetCol := pgx.Identifier{state.columnNames[flagsetKey]}.Sanitize()

	if state.flagset != "" {
		query = fmt.Sprintf("SELECT %s, %s FROM %s WHERE %s = $1 ORDER BY %s",
			flagNameCol, configCol, tableCol, flagsetCol, flagNameCol)
	} else {
		query = fmt.Sprintf("SELECT %s, %s FROM %s ORDER BY %s",
			flagNameCol, configCol, tableCol, flagNameCol)
	}

	return query
}

// getColumnNames returns the column names to use for database queries.
// If r.Columns is provided, it merges those values with defaultColumns,
// using defaults for any missing entries.
func (r *Retriever) getColumnNames() map[string]string {
	// Start with a copy of defaultColumns
	columns := make(map[string]string)
	maps.Copy(columns, defaultColumns())

	// Override with any provided custom columns
	if r.Columns != nil {
		maps.Copy(columns, r.Columns)
	}

	return columns
}

// flagsetName is the flag set to filter on: empty for none and for the default one.
func flagsetName(flagset *string) string {
	if flagset != nil && *flagset != "" && *flagset != stringsx.DefaultFlagSetName {
		return *flagset
	}

	return ""
}

// compile-time check of the interface implemented by the type.
var _ retriever.InitializableRetriever = (*Retriever)(nil)
