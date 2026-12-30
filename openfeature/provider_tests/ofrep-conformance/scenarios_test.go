package ofrepconformance_test

import (
	"encoding/json/v2"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ofrepconformance "github.com/blackbirdworks/semaphore/openfeature/provider_tests/ofrep-conformance"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	bulkSame    = "same"
	bulkError   = "error"
	bulkOmitted = "omitted"
)

// scenario is one row of ../ofrep-scenarios/scenarios.json, the language neutral table of what the relay answers.
type scenario struct {
	Context  map[string]any `json:"context"`
	Body     map[string]any `json:"body"`
	Metadata map[string]any `json:"metadata"`
	Name     string         `json:"name"`
	// AbsentMetadata are the entries the metadata must not have.
	AbsentMetadata []string `json:"absentMetadata"`
	Source         string   `json:"source"`
	Flag           string   `json:"flag"`
	Bulk           string   `json:"bulk"`
	Absent         []string `json:"absent"`
	Status         int      `json:"status"`
}

func loadScenarios(t *testing.T) []scenario {
	t.Helper()

	raw, err := os.ReadFile(filepath.Join("..", "ofrep-scenarios", "scenarios.json"))
	require.NoError(t, err)

	var table struct {
		Scenarios []scenario `json:"scenarios"`
	}

	require.NoError(t, json.Unmarshal(raw, &table, jsonkit.Lenient()))
	require.NotEmpty(t, table.Scenarios)

	for idx := range table.Scenarios {
		assert.Contains(
			t,
			[]string{"spec", "provider", "relay"},
			table.Scenarios[idx].Source,
			table.Scenarios[idx].Name,
		)
	}

	return table.Scenarios
}

// assertFields checks the fields a scenario expects of one evaluation result.
func assertFields(t *testing.T, rec *recorder, got map[string]any, scen *scenario, withReason bool) {
	t.Helper()

	for field, want := range scen.Body {
		if field == jsonReasonField && !withReason {
			continue
		}

		if assert.Equal(t, want, got[field], "field %s of %v", field, got) &&
			(field == jsonReasonField || field == jsonErrorCodeField) {
			rec.add([]string{ofrepconformance.EnumID(field, text(want))})
		}
	}

	for _, field := range scen.Absent {
		if field == jsonReasonField && !withReason {
			continue
		}

		assert.NotContains(t, got, field)
	}

	if len(scen.Metadata) > 0 {
		//nolint:errcheck // optional type assertion; zero value fails assertion
		gotMeta, _ := got["metadata"].(map[string]any)
		for key, want := range scen.Metadata {
			assert.Equal(t, want, gotMeta[key], "metadata %s of %v", key, got)
		}

		for _, key := range scen.AbsentMetadata {
			assert.NotContains(t, gotMeta, key, "metadata of %v", got)
		}
	}
}

// assertSingleAndBulkAgree checks that the bulk item of the flag has the fields of the single answer, or that the bulk
// response has no item for a flag that the single endpoint does not find.
func assertSingleAndBulkAgree(t *testing.T, hns *harness, base string, scen *scenario, body []byte) {
	t.Helper()

	single := hns.send(t, &request{
		method: http.MethodPost, url: base + singleFlagPrefix + scen.Flag,
		headers: keyHeader(), body: string(body),
	})
	bulk := hns.send(t, &request{
		method: http.MethodPost, url: base + bulkFlagsPath, headers: keyHeader(), body: string(body),
	})
	require.Equal(t, http.StatusOK, bulk.status, string(bulk.body))

	singleAnswer := decodeObject(t, single.body)
	item, found := parseBulkFlags(t, bulk.body)[scen.Flag]

	if scen.Status == http.StatusNotFound {
		assert.False(t, found, "the bulk response has an item for %s", scen.Flag)

		return
	}

	require.True(t, found)

	fields := []string{jsonValueField, "variant", jsonReasonField, "metadata"}
	if scen.Status != http.StatusOK {
		// an error answer of the single endpoint has the error code only
		fields = []string{jsonErrorCodeField, jsonValueField}
	}

	// the cacheable keys are a hint of the single evaluation: the bulk endpoints never send them (endpoints.md)
	for _, key := range []string{"semaphore_cacheable", "gofeatureflag_cacheable"} {
		if meta, isMap := singleAnswer["metadata"].(map[string]any); isMap {
			delete(meta, key)

			if len(meta) == 0 {
				delete(singleAnswer, "metadata")
			}
		}
	}

	for _, field := range fields {
		assert.Equal(t, singleAnswer[field], item[field], "field %s of %v and %v", field, singleAnswer, item)
	}
}

func conformanceScenarios(t *testing.T, hns *harness) {
	t.Helper()

	flags, err := os.ReadFile(filepath.Join("..", "ofrep-scenarios", "flags.yaml"))
	require.NoError(t, err)

	base := startRelayWithFlags(t, string(flags))

	scenarios := loadScenarios(t)

	for idx := range scenarios {
		scen := scenarios[idx]

		body, marshalErr := json.Marshal(map[string]any{jsonContext: scen.Context}, jsonkit.Wire())
		require.NoError(t, marshalErr)

		t.Run("single: "+scen.Name, func(t *testing.T) {
			t.Parallel()

			res := hns.send(t, &request{
				method: http.MethodPost, url: base + singleFlagPrefix + scen.Flag,
				headers: keyHeader(), body: string(body),
			})
			res.wantStatus(t, scen.Status)
			assertFields(t, hns.rec, decodeObject(t, res.body), &scen, true)
			res.wantValidBody(t)
		})

		// the bulk item of a flag says what the single evaluation says: a difference between the two cannot hide in a
		// scenario that checks only the fields it names
		t.Run("same answer, single and bulk: "+scen.Name, func(t *testing.T) {
			t.Parallel()

			assertSingleAndBulkAgree(t, hns, base, &scen, body)
		})

		t.Run("bulk: "+scen.Name, func(t *testing.T) {
			t.Parallel()

			res := hns.send(t, &request{
				method: http.MethodPost, url: base + bulkFlagsPath, headers: keyHeader(), body: string(body),
			})
			res.wantStatus(t, http.StatusOK)
			require.Equal(t, http.StatusOK, res.status, string(res.body))

			defer res.wantValidBody(t)

			item, found := parseBulkFlags(t, res.body)[scen.Flag]

			switch scen.Bulk {
			case bulkOmitted:
				assert.False(t, found, "the bulk response has an item for %s", scen.Flag)
			case bulkError:
				require.True(t, found)
				assert.Equal(t, scen.Body[jsonErrorCodeField], item[jsonErrorCodeField])
				assert.NotContains(t, item, jsonValueField)
			case bulkSame:
				require.True(t, found)
				assertFields(t, hns.rec, item, &scen, true)
			}
		})
	}
}
