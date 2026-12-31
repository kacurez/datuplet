// Package main is the HTTP JSON Extractor component: fetches JSON arrays
// from HTTP endpoints (with optional pagination) and writes them to the
// data lake via the DataGateway.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	sdk "github.com/datuplet/datuplet/sdk/go"
	dgarrow "github.com/datuplet/datuplet/sdk/go/arrow"
)

// PaginationConfig defines how to paginate through API results.
type PaginationConfig struct {
	Type          string `json:"type"`            // "page" or "offset"
	Param         string `json:"param"`           // query parameter name (e.g., "page", "offset")
	Start         int    `json:"start"`           // starting value (default: 1 for page, 0 for offset)
	Increment     int    `json:"increment"`       // increment per page (default: 1 for page, page_size for offset)
	PageSize      int    `json:"page_size"`       // results per page
	SizeParam     string `json:"size_param"`      // query parameter for page size (optional)
	MaxPages      int    `json:"max_pages"`       // max pages to fetch (0 = unlimited)
	MaxRecords    int    `json:"max_records"`     // max total records to fetch (0 = unlimited)
	StopWhenEmpty bool   `json:"stop_when_empty"` // stop when empty page received (default: true)
}

// FieldMapping selects a source value (by dot-path) and renames it to an
// output column. Used by the optional `fields` projection.
type FieldMapping struct {
	Path string `json:"path"`
	Name string `json:"name"`
}

// Config is the http-json-extractor component config.
type Config struct {
	URL        string            `json:"url"`
	ArrayPath  string            `json:"array_path"`
	TableName  string            `json:"table_name"`
	Headers    map[string]string `json:"headers"`
	Pagination *PaginationConfig `json:"pagination"`
	Fields     []FieldMapping    `json:"fields"`
	Cursor     *CursorConfig     `json:"cursor"`

	// SchemaInference selects the output column typing when no
	// outputs `columns` mapping applies (see columns.go's
	// newExtractorSink): "typed" (default, including "") infers a per-column
	// Arrow type from the first batch; "strings" is the compatibility
	// escape hatch restoring the pre-typed-inference all-String behavior. A
	// declared mapping overrides this entirely, in either case.
	SchemaInference string `json:"schema_inference"`
}

// columnNameRe validates author-controlled projected output-column names.
var columnNameRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,127}$`)

// tableNameRe is the table name pattern of the pipeline doc.
var tableNameRe = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,127}$`)

// ParseAndValidate checks the config before any network or writer work.
func ParseAndValidate(cfg *Config) error {
	if cfg.URL == "" {
		return fmt.Errorf("config.url is required")
	}
	switch cfg.SchemaInference {
	case "", schemaInferenceTyped, schemaInferenceStrings:
		// ok — "" defaults to schemaInferenceTyped at sink-construction time.
	default:
		return fmt.Errorf("config.schema_inference %q must be %q or %q", cfg.SchemaInference, schemaInferenceTyped, schemaInferenceStrings)
	}
	seen := make(map[string]bool, len(cfg.Fields))
	for i, f := range cfg.Fields {
		if f.Path == "" {
			return fmt.Errorf("fields[%d].path is required", i)
		}
		if !columnNameRe.MatchString(f.Name) {
			return fmt.Errorf("fields[%d].name %q must match ^[A-Za-z_][A-Za-z0-9_]{0,127}$", i, f.Name)
		}
		if seen[f.Name] {
			return fmt.Errorf("fields[%d].name %q is duplicated", i, f.Name)
		}
		seen[f.Name] = true
	}
	if c := cfg.Cursor; c != nil {
		if c.Field == "" || c.Param == "" {
			return fmt.Errorf("cursor.field and cursor.param are required")
		}
		if p := cfg.Pagination; p != nil && p.Type != "" && (c.Param == p.Param || c.Param == p.SizeParam) {
			return fmt.Errorf("cursor.param %q is also a pagination parameter", c.Param)
		}
		if c.Initial != "" {
			if _, err := parseCursorValue(c.Initial); err != nil {
				return fmt.Errorf("cursor.initial: %w", err)
			}
		}
	}
	if table := resolveOutputTable(cfg.TableName, cfg.ArrayPath); !tableNameRe.MatchString(table) {
		if cfg.TableName == "" {
			return fmt.Errorf("array_path %q cannot serve as the output table name (must match %s); set table_name", table, tableNameRe)
		}
		return fmt.Errorf("table_name %q must match %s", table, tableNameRe)
	}
	return nil
}

// unknownKeysWarning formats the "late field dropped" WARN log for both
// runExtraction and runPaginatedExtraction. keys is the (possibly capped)
// distinct name list and dropped is the exact affected-record count from
// sink.UnknownKeys(). The cap disclosure is only appended when the name list
// is actually at dgarrow.MaxTrackedUnknownKeys — otherwise it's already
// complete and an unconditional caveat would just be noise.
func unknownKeysWarning(dropped int64, keys []string) string {
	msg := fmt.Sprintf("output schema was fixed from the first %d records; %d later record(s) carried field(s) missing from that schema and those values were NOT written: %v", dgarrow.DefaultBatchRows, dropped, keys)
	if len(keys) == dgarrow.MaxTrackedUnknownKeys {
		msg += fmt.Sprintf(" (name list capped at %d distinct names; more may be affected)", dgarrow.MaxTrackedUnknownKeys)
	}
	return msg
}

// commitAndStatus commits all outputs, logs per-table results, and emits the
// status message. Iterates result.Buckets (no [0] indexing).
func commitAndStatus(ctx context.Context, client *sdk.Client, sourceURL string) error {
	result, err := client.Commit(ctx)
	if err != nil {
		return fmt.Errorf("commit failed: %w", err)
	}
	if !result.Success {
		if detail := result.FailureDetail(); detail != "" {
			return fmt.Errorf("commit returned failure: %s", detail)
		}
		return fmt.Errorf("commit returned failure (gateway reported no error detail; check the gateway sidecar log)")
	}
	var rows int64
	for _, b := range result.Buckets {
		for _, t := range b.Tables {
			client.Log(ctx, "INFO", fmt.Sprintf("Committed %s.%s: files=%d, rows=%d", t.Bucket, t.Table, t.FilesAdded, t.RowsAdded))
			rows += t.RowsAdded
		}
	}
	sdk.StatusMessage(fmt.Sprintf("extracted %d records from %s", rows, sourceURL))
	return nil
}

func main() {
	// Check for sample mode
	if os.Getenv("DATUPLET_MODE") == "sample" {
		if err := runSampleMode(); err != nil {
			fmt.Fprintf(os.Stderr, "Sample mode error: %v\n", err)
			os.Exit(1)
		}
		return
	}

	ctx := context.Background()

	// Connect to gateway
	client, err := sdk.New(ctx)
	if err != nil {
		sdk.ExitStartError(err)
	}
	defer client.Close()

	// Log SDK build info first (rebuild diagnostics), then the started line.
	client.Log(ctx, "INFO", sdk.BuildInfo().String())

	cfg := client.Config()
	client.Log(ctx, "INFO", fmt.Sprintf("HTTP JSON Extractor started: execution=%s", cfg.ExecutionID))

	// Parse + validate component config before any network or writer work.
	var compCfg Config
	if err := client.ParseConfig(&compCfg); err != nil {
		sdk.ExitUserError(fmt.Sprintf("failed to parse config: %v", err))
	}
	if err := ParseAndValidate(&compCfg); err != nil {
		sdk.ExitUserError(err.Error())
	}

	outputTable := resolveOutputTable(compCfg.TableName, compCfg.ArrayPath)

	cur, err := startCursor(ctx, client, &compCfg, &cfg)
	if err != nil {
		if sdk.IsUserError(err) || status.Code(err) == codes.Unknown {
			sdk.ExitUserError(err.Error())
		}
		sdk.ExitAppError(err.Error())
	}

	// Paginated mode - stream data incrementally, page by page.
	if compCfg.Pagination != nil && compCfg.Pagination.Type != "" {
		if err := runPaginatedExtraction(ctx, client, &compCfg, outputTable, cur); err != nil {
			var we *dgarrow.WriteError
			if errors.As(err, &we) && !sdk.IsUserError(err) {
				sdk.ExitAppError(fmt.Sprintf("paginated extraction failed: %v", err))
			}
			sdk.ExitUserError(fmt.Sprintf("paginated extraction failed: %v", err))
		}
		return
	}

	// Single-request mode.
	client.Log(ctx, "INFO", fmt.Sprintf("Fetching JSON from: %s", cur.redact(compCfg.URL)))

	sink, err := newExtractorSink(ctx, client, outputTable, compCfg.Fields, &cfg, compCfg.SchemaInference)
	if err != nil {
		// Always a construction-time config problem (e.g. an unrecognized
		// declared column type) — never infrastructure. See newExtractorSink.
		sdk.ExitUserError(err.Error())
	}

	body, err := fetchStream(ctx, compCfg.URL, compCfg.Headers)
	if err != nil {
		finishQuietly(sink) // sink may already own an open writer; os.Exit skips defers
		sdk.ExitUserError(fmt.Sprintf("failed to fetch JSON: %s", cur.redact(err.Error())))
	}
	recordCap := effectiveRecordCap(0, cfg.PreviewRowLimit)
	added := 0
	add := func(rec map[string]any) error { return cur.hideValue(sink.Add(rec), compCfg.Fields) }
	_, err = decodeRecords(body, compCfg.ArrayPath, func(rec map[string]any) error {
		if err := cur.write(rec, add); err != nil {
			return err
		}
		added++
		if recordCap > 0 && added >= recordCap {
			return errRecordCapReached
		}
		return nil
	})
	body.Close()
	n := added
	if errors.Is(err, errRecordCapReached) {
		client.Log(ctx, "INFO", fmt.Sprintf("Reached preview row cap: %d", recordCap))
		err = nil
	}
	if err != nil {
		finishQuietly(sink)
		var we *dgarrow.WriteError
		if errors.As(err, &we) && !sdk.IsUserError(err) {
			sdk.ExitAppError(err.Error())
		}
		// Everything else, including a *dgarrow.TypeViolationError bubbled up
		// from sink.Add (via decodeRecords' fn callback) and plain JSON
		// decode errors, is a user data-shape problem.
		sdk.ExitUserError(fmt.Sprintf("failed to fetch JSON: %v", err))
	}
	client.Log(ctx, "INFO", fmt.Sprintf("Fetched %d records", n))

	rows, closeResult, err := sink.Finish()
	if err = cur.hideValue(err, compCfg.Fields); err != nil {
		// Finish() can replay a buffered pending batch (inference modes) and
		// discover a *dgarrow.TypeViolationError there for the first time —
		// that is a user data-shape problem (exit 1), not infrastructure, so
		// it must NOT fall through to ExitAppError unconditionally. Same
		// WriteError-first classification as the decode-path above.
		var we *dgarrow.WriteError
		if errors.As(err, &we) && !sdk.IsUserError(err) {
			sdk.ExitAppError(err.Error())
		}
		sdk.ExitUserError(fmt.Sprintf("output table %q: %v", outputTable, err))
	}
	if rows == 0 {
		client.Log(ctx, "WARN", "No records found")
		if err := writeEmptyOutput(ctx, client, outputTable); err != nil {
			if sdk.IsUserError(err) {
				sdk.ExitUserError(err.Error())
			}
			sdk.ExitAppError(err.Error())
		}
		// A per-table failure arrives as a successful RPC with Success=false.
		result, err := client.Commit(ctx)
		if err != nil {
			sdk.ExitAppError(fmt.Sprintf("commit failed: %v", err))
		}
		if !result.Success {
			sdk.ExitAppError(fmt.Sprintf("commit returned failure: %s", result.FailureDetail()))
		}
		sdk.StatusMessage("extracted 0 records (empty response)")
		return
	}
	client.Log(ctx, "INFO", fmt.Sprintf("Completed output %s.%s: %d rows", sink.Writer().Bucket(), sink.Writer().Table(), closeResult.TotalRows))
	if keys, dropped := sink.UnknownKeys(); dropped > 0 {
		client.Log(ctx, "WARN", unknownKeysWarning(dropped, keys))
	}

	if err := cur.save(ctx, client); err != nil {
		if sdk.IsUserError(err) {
			sdk.ExitUserError(err.Error())
		}
		sdk.ExitAppError(err.Error())
	}
	if err := commitAndStatus(ctx, client, cur.redact(compCfg.URL)); err != nil {
		sdk.ExitAppError(err.Error())
	}
	client.Log(ctx, "INFO", "HTTP JSON extraction completed successfully")
}

// startCursor reads the state for config.cursor, nil without one, and adds the
// cursor to the URL. It refuses a defaulted write mode before anything is
// fetched: the default replace would leave only the newest records.
func startCursor(ctx context.Context, client *sdk.Client, cfg *Config, sdkCfg *sdk.Config) (*cursor, error) {
	if cfg.Cursor == nil {
		return nil, nil
	}
	if len(sdkCfg.DefaultedModeOutputs) > 0 {
		return nil, fmt.Errorf("config.cursor needs an explicit write mode, because the default replace would wipe what earlier runs wrote: set write: {mode: append} (or another mode) on %s",
			strings.Join(sdkCfg.DefaultedModeOutputs, ", "))
	}
	state, err := client.State(ctx)
	if err != nil {
		return nil, err
	}
	cur, err := newCursor(*cfg.Cursor, state)
	if err != nil {
		return nil, err
	}
	if cfg.URL, err = cur.requestURL(cfg.URL); err != nil {
		return nil, err
	}
	if p := cfg.Pagination; p != nil && p.Type != "" {
		// A preview's row cap does not count: it stores nothing.
		cur.limited = (p.MaxRecords > 0 || p.MaxPages > 0) && sdkCfg.PreviewRowLimit == 0
	}
	client.Log(ctx, "INFO", cur.String())
	return cur, nil
}

// effectiveRecordCap combines pagination.max_records (0 = unlimited) with the
// preview row cap (0 = not a preview): the smaller non-zero value, 0 if both
// are unset.
func effectiveRecordCap(maxRecords int, previewRowLimit int64) int {
	if previewRowLimit > 0 && (maxRecords == 0 || int64(maxRecords) > previewRowLimit) {
		return int(previewRowLimit)
	}
	return maxRecords
}

// sinkBatchRows returns the sink batch size to use under a preview cap, or 0
// to keep dgarrow.DefaultBatchRows (not a preview, or the cap is larger).
func sinkBatchRows(previewRowLimit int64) int {
	if previewRowLimit > 0 && previewRowLimit < int64(dgarrow.DefaultBatchRows) {
		return int(previewRowLimit)
	}
	return 0
}

// errRecordCapReached stops decodeRecords once the record cap has been written.
var errRecordCapReached = errors.New("record cap reached")

// runPaginatedExtraction handles paginated API extraction with streaming writes.
func runPaginatedExtraction(ctx context.Context, client *sdk.Client, cfg *Config, outputTable string, cur *cursor) error {
	pagination := cfg.Pagination
	// Set defaults
	if pagination.StopWhenEmpty == false && pagination.MaxPages == 0 && pagination.MaxRecords == 0 {
		// Default to stop on empty if no other limits set
		pagination.StopWhenEmpty = true
	}

	// Determine start value
	currentValue := pagination.Start
	if pagination.Type == "page" && currentValue == 0 {
		currentValue = 1 // Pages typically start at 1
	}

	// Determine increment
	increment := pagination.Increment
	if increment == 0 {
		if pagination.Type == "offset" {
			increment = pagination.PageSize
		} else {
			increment = 1
		}
	}

	// One sink across all pages: the schema is fixed after the first batch
	// and every batch ships as its own IPC stream/POST.
	sdkCfg := client.Config() // cheap: rebuilds from the already-fetched proto config, no RPC
	sink, err := newExtractorSink(ctx, client, outputTable, cfg.Fields, &sdkCfg, cfg.SchemaInference)
	if err != nil {
		// Always a construction-time config problem (e.g. an unrecognized
		// declared column type), never infrastructure — classified correctly
		// by main's caller below since it is not a *dgarrow.WriteError.
		return err
	}
	// Unlike main (which os.Exit's and thus skips defers), this function
	// returns errors, so this defer genuinely runs on every early return —
	// closing any writer an earlier page already opened before a later
	// page's failure aborts the run. Finish is idempotent, so this is a
	// no-op once the normal tail below has already called it.
	defer finishQuietly(sink)

	client.Log(ctx, "INFO", fmt.Sprintf("Starting paginated extraction from: %s (type=%s, param=%s, page_size=%d)",
		cur.redact(cfg.URL), pagination.Type, pagination.Param, pagination.PageSize))

	recordCap := effectiveRecordCap(pagination.MaxRecords, sdkCfg.PreviewRowLimit)
	totalRecords := 0
	pageCount := 0
	pageEnd := false // stopped by a limit at the end of a page, with maybe more to come
	add := func(rec map[string]any) error { return cur.hideValue(sink.Add(rec), cfg.Fields) }

	// fetchPage passes the records of the page at currentValue to fn and returns
	// their number.
	fetchPage := func(number int, fn func(map[string]any) error) (int, error) {
		pageURL, err := buildPaginatedURL(cfg.URL, pagination, currentValue)
		if err != nil {
			return 0, fmt.Errorf("failed to build paginated URL: %w", err)
		}
		client.Log(ctx, "INFO", fmt.Sprintf("Fetching page %d: %s", number, cur.redact(pageURL)))
		body, err := fetchStream(ctx, pageURL, cfg.Headers)
		if err != nil {
			return 0, fmt.Errorf("failed to fetch page %d: %s", number, cur.redact(err.Error()))
		}
		defer body.Close()
		objects, err := decodeRecords(body, cfg.ArrayPath, fn)
		if err != nil {
			return 0, fmt.Errorf("failed to fetch page %d: %w", number, err)
		}
		return objects, nil
	}

	for {
		// Check max pages limit
		if pagination.MaxPages > 0 && pageCount >= pagination.MaxPages {
			client.Log(ctx, "INFO", fmt.Sprintf("Reached max pages limit: %d", pagination.MaxPages))
			pageEnd = true
			break
		}

		// Fetch + stream-decode the page, feeding the sink. Every decoded
		// object counts toward pageObjects (for empty/partial-page detection)
		// but only records under the max_records cap are written.
		truncated := false
		pageObjects, err := fetchPage(pageCount+1, func(rec map[string]any) error {
			if recordCap > 0 && totalRecords >= recordCap {
				truncated = true
				return cur.pass(rec) // keep counting the page; stop writing
			}
			totalRecords++
			return cur.write(rec, add)
		})
		if err != nil {
			return err
		}
		if truncated {
			client.Log(ctx, "INFO", fmt.Sprintf("Truncating to max records limit: %d", recordCap))
		}

		// Check if we should stop
		if pageObjects == 0 {
			if pagination.StopWhenEmpty {
				client.Log(ctx, "INFO", "Received empty page, stopping pagination")
				break
			}
		}

		pageCount++
		client.Log(ctx, "INFO", fmt.Sprintf("Page %d: fetched %d records (total: %d)", pageCount, pageObjects, totalRecords))

		partial := pagination.PageSize > 0 && pageObjects < pagination.PageSize

		// Check if we've hit max records
		if recordCap > 0 && totalRecords >= recordCap {
			client.Log(ctx, "INFO", fmt.Sprintf("Reached max records limit: %d", recordCap))
			pageEnd = !truncated && !partial
			currentValue += increment
			break
		}

		// Stop if this page had fewer records than page_size (likely last page)
		if partial {
			client.Log(ctx, "INFO", "Received partial page, stopping pagination")
			break
		}

		// Move to next page
		currentValue += increment
	}

	// Whether the cursor may advance to the last record written depends on the
	// one that follows it, which is on the next page.
	if pageEnd && cur != nil && cur.limited {
		client.Log(ctx, "INFO", "Looking for the record after the limit, for the cursor")
		cur.open = true
		for i := 1; cur.open && i <= maxLookahead; i++ {
			objects, err := fetchPage(pageCount+i, cur.pass)
			if err != nil {
				return err
			}
			// An empty page is the end only where the loop above stops at one.
			cur.open = objects == 0 && !pagination.StopWhenEmpty && pagination.PageSize == 0
			currentValue += increment
		}
	}
	dropped, err := cur.finish(add)
	if err != nil {
		return err
	}
	if dropped > 0 {
		totalRecords -= dropped
		client.Log(ctx, "INFO", fmt.Sprintf("Left the last %d records within the limit to the next run: more follow, or may follow, with the same %s", dropped, cur.Field))
	}

	// Flush + close (no writer when zero records, see below).
	rows, closeResult, err := sink.Finish()
	if err = cur.hideValue(err, cfg.Fields); err != nil {
		// Returned unwrapped: main's pagination-branch classifier (in main())
		// does the same errors.As(*dgarrow.WriteError) check as the
		// single-request tail, so a *dgarrow.WriteError still exits
		// FailedApplication while a *dgarrow.TypeViolationError — discovered
		// here for the first time if it surfaced while Finish replayed a
		// buffered pending batch — correctly falls through to FailedUser.
		return err
	}
	if rows > 0 {
		client.Log(ctx, "INFO", fmt.Sprintf("Completed output %s.%s: %d rows", sink.Writer().Bucket(), sink.Writer().Table(), closeResult.TotalRows))
	} else {
		if err := writeEmptyOutput(ctx, client, outputTable); err != nil {
			return err
		}
		client.Log(ctx, "INFO", fmt.Sprintf("Completed output %s: 0 rows", outputTable))
	}
	if keys, dropped := sink.UnknownKeys(); dropped > 0 {
		client.Log(ctx, "WARN", unknownKeysWarning(dropped, keys))
	}

	if err := cur.save(ctx, client); err != nil {
		return err
	}
	if err := commitAndStatus(ctx, client, cur.redact(cfg.URL)); err != nil {
		return &dgarrow.WriteError{Err: err}
	}
	client.Log(ctx, "INFO", fmt.Sprintf("Paginated extraction completed: %d pages, %d total records", pageCount, totalRecords))
	return nil
}

// buildPaginatedURL constructs the URL for a specific page/offset value.
func buildPaginatedURL(baseURL string, pagination *PaginationConfig, value int) (string, error) {
	u, err := url.Parse(baseURL)
	if err != nil {
		return "", fmt.Errorf("invalid base URL: %w", err)
	}

	// Start with existing query parameters
	q := u.Query()

	// Add pagination parameter
	q.Set(pagination.Param, strconv.Itoa(value))

	// Add page size parameter if configured
	if pagination.SizeParam != "" && pagination.PageSize > 0 {
		q.Set(pagination.SizeParam, strconv.Itoa(pagination.PageSize))
	}

	u.RawQuery = encodeQuery(q)

	return u.String(), nil
}

// encodeQuery encodes and then unescapes brackets (some APIs like Treasury
// expect raw brackets).
func encodeQuery(q url.Values) string {
	return unescapeBrackets(q.Encode())
}

func unescapeBrackets(encoded string) string {
	encoded = strings.ReplaceAll(encoded, "%5B", "[")
	return strings.ReplaceAll(encoded, "%5D", "]")
}

// fetchJSON fetches and parses JSON from the given URL.
func fetchJSON(ctx context.Context, url, arrayPath string, headers map[string]string) ([]map[string]any, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	// Add headers
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("HTTP request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP error: %s", resp.Status)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read response: %w", err)
	}

	return parseJSON(body, arrayPath)
}

// parseJSON parses JSON body into records, handling both array and wrapped formats.
func parseJSON(body []byte, arrayPath string) ([]map[string]any, error) {
	// Bare array of record objects: [ {...}, {...} ]
	var records []map[string]any
	if err := json.Unmarshal(body, &records); err == nil {
		return records, nil
	}

	// Positional array whose records live in a nested array element, e.g. the
	// World Bank API's [ {..pagination metadata..}, [ {..records..} ] ]. A bare
	// record array never has a top-level element that is itself an array, so
	// this branch only changes behaviour for the positional shape.
	var positional []any
	if err := json.Unmarshal(body, &positional); err == nil {
		// Prefer a nested array of records over the top-level elements.
		for _, el := range positional {
			if inner, ok := el.([]any); ok {
				return recordsFromSlice(inner), nil
			}
		}
		// No nested array: fall back to the top-level object elements.
		return recordsFromSlice(positional), nil
	}

	// Object wrapping an array field: { "results": [ ... ] }.
	var wrapper map[string]any
	if err := json.Unmarshal(body, &wrapper); err != nil {
		return nil, fmt.Errorf("failed to parse JSON: %w", err)
	}

	// Find array in wrapper
	arrayKey := arrayPath
	if arrayKey == "" {
		// Auto-detect: look for first array field
		for k, v := range wrapper {
			if _, ok := v.([]any); ok {
				arrayKey = k
				break
			}
		}
	}

	if arrayKey == "" {
		return nil, fmt.Errorf("no array found in JSON response, specify array_path in config")
	}

	arrayData, ok := wrapper[arrayKey].([]any)
	if !ok {
		return nil, fmt.Errorf("field '%s' is not an array", arrayKey)
	}

	return recordsFromSlice(arrayData), nil
}

// recordsFromSlice converts a slice of decoded JSON values into records,
// keeping only the object-valued elements.
func recordsFromSlice(items []any) []map[string]any {
	records := make([]map[string]any, 0, len(items))
	for _, item := range items {
		if record, ok := item.(map[string]any); ok {
			records = append(records, record)
		}
	}
	return records
}

// resolveOutputTable applies the table_name > array_path > "data" precedence.
func resolveOutputTable(tableName, arrayPath string) string {
	switch {
	case tableName != "":
		return tableName
	case arrayPath != "":
		return arrayPath
	default:
		return "data"
	}
}

// getColumns extracts sorted column names from records, flattening nested objects.
func getColumns(records []map[string]any) []string {
	columnSet := make(map[string]bool)

	for _, record := range records {
		collectColumns("", record, columnSet)
	}

	columns := make([]string, 0, len(columnSet))
	for col := range columnSet {
		columns = append(columns, col)
	}
	sort.Strings(columns)
	return columns
}

// collectColumns recursively collects column names, flattening nested objects.
func collectColumns(prefix string, data map[string]any, columns map[string]bool) {
	for k, v := range data {
		colName := k
		if prefix != "" {
			colName = prefix + "." + k
		}

		switch val := v.(type) {
		case map[string]any:
			// Flatten nested object
			collectColumns(colName, val, columns)
		case []any:
			// Skip arrays (or could serialize as JSON string)
			columns[colName] = true
		default:
			columns[colName] = true
		}
	}
}

// SampleOutput is the JSON output structure for sample mode.
type SampleOutput struct {
	Schema   []ColumnSchema   `json:"schema"`
	Sample   []map[string]any `json:"sample"`
	RowsRead int              `json:"rows_read"`
	Source   string           `json:"source"`
}

// ColumnSchema describes a column in the data.
type ColumnSchema struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// runSampleMode fetches sample data from URL and outputs JSON to stdout.
func runSampleMode() error {
	// Parse limit from env
	limit := 10
	if limitStr := os.Getenv("DATUPLET_SAMPLE_LIMIT"); limitStr != "" {
		if l, err := strconv.Atoi(limitStr); err == nil && l > 0 {
			limit = l
		}
	}

	// Get config from DATUPLET_CONFIG env var
	configJSON := os.Getenv("DATUPLET_CONFIG")
	if configJSON == "" {
		return fmt.Errorf("DATUPLET_CONFIG environment variable is required")
	}

	var compCfg struct {
		URL       string            `json:"url"`
		ArrayPath string            `json:"array_path"`
		Headers   map[string]string `json:"headers"`
	}
	if err := json.Unmarshal([]byte(configJSON), &compCfg); err != nil {
		return fmt.Errorf("failed to parse config: %w", err)
	}

	if compCfg.URL == "" {
		return fmt.Errorf("config.url is required")
	}

	// Fetch JSON data
	ctx := context.Background()
	records, err := fetchJSON(ctx, compCfg.URL, compCfg.ArrayPath, compCfg.Headers)
	if err != nil {
		return fmt.Errorf("failed to fetch JSON: %w", err)
	}

	// Limit records
	if len(records) > limit {
		records = records[:limit]
	}

	// Infer schema from sample data
	schema := inferJSONSchema(records)

	// Build output
	output := SampleOutput{
		Schema:   schema,
		Sample:   records,
		RowsRead: len(records),
		Source:   compCfg.URL,
	}

	// Output JSON to stdout
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(output)
}

// inferJSONSchema infers column types from JSON records.
func inferJSONSchema(records []map[string]any) []ColumnSchema {
	if len(records) == 0 {
		return nil
	}

	// Get column names
	columns := getColumns(records)

	// Infer types for each column
	schema := make([]ColumnSchema, len(columns))
	for i, col := range columns {
		schema[i] = ColumnSchema{
			Name: col,
			Type: inferColumnTypeFromJSON(records, col),
		}
	}

	return schema
}

// inferColumnTypeFromJSON infers the type of a column from JSON values.
func inferColumnTypeFromJSON(records []map[string]any, column string) string {
	hasInt := false
	hasFloat := false
	hasBool := false
	hasArray := false
	hasObject := false

	for _, record := range records {
		val := getValueRaw(record, column)
		if val == nil {
			continue
		}

		switch v := val.(type) {
		case bool:
			hasBool = true
		case float64:
			if v == float64(int64(v)) {
				hasInt = true
			} else {
				hasFloat = true
			}
		case []any:
			hasArray = true
		case map[string]any:
			hasObject = true
		default:
			// String or other
			return "string"
		}
	}

	if hasArray {
		return "array"
	}
	if hasObject {
		return "object"
	}
	if hasBool && !hasInt && !hasFloat {
		return "boolean"
	}
	if hasFloat {
		return "float"
	}
	if hasInt {
		return "integer"
	}
	return "string"
}

// getValueRaw gets a raw value from a record, supporting dot notation.
func getValueRaw(record map[string]any, path string) any {
	parts := strings.Split(path, ".")
	var current any = record

	for _, part := range parts {
		if m, ok := current.(map[string]any); ok {
			current = m[part]
		} else {
			return nil
		}
	}

	return current
}
