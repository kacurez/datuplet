// Package commitproto defines what the Data Gateway and pipeline-api exchange
// around a component's commit: begin at gateway start, prepare before the
// catalog commits, check right before each of them, complete after them, and
// block when a stored intent cannot be carried out. Before maintenance that deletes, the gateway also asks whether
// an unresolved intent names a table (op "unresolved").
//
// The routes are POST <RoutePrefix>/{run_id}/components/{component}/<op>,
// authenticated with the run token. A refusal is an ErrorResponse.
package commitproto

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"unicode/utf8"

	"github.com/google/uuid"
)

// RoutePrefix is the path under which pipeline-api serves the protocol.
const RoutePrefix = "/internal/v1/runs"

// MaxStateBytes bounds a component's key-value state.
const MaxStateBytes = 64 << 10

// Kinds of an ErrorResponse.
const (
	KindUnauthorized      = "unauthorized"
	KindInvalidRequest    = "invalid_request"
	KindUnknownRun        = "unknown_run"
	KindUnknownComponent  = "unknown_component" // not in the run's pipeline (any more)
	KindRunFinished       = "run_finished"      // the run is finished or cancelled, or its project is being deleted
	KindComponentHeld     = "component_held"    // another unfinished run holds the component; retry, see BeginResponse
	KindStaleEpoch        = "stale_epoch"       // a later begin, a state reset or a completed recovery ended this epoch
	KindAlreadyCommitted  = "already_committed" // this run already committed this component
	KindIntentUnresolved  = "intent_unresolved" // an earlier intent must be carried out first
	KindIntentBlocked     = "intent_blocked"    // an operator has to abandon the intent
	KindIntentMismatch    = "intent_mismatch"   // a different intent is stored for this attempt
	KindUnknownIntent     = "unknown_intent"    // never prepared, or abandoned
	KindIntentCompleted   = "intent_completed"  // only of a check: the intent was carried out
	KindPreviewIsReadOnly = "preview_read_only" // a preview only begins
	KindTableNotDeclared  = "table_not_declared"
	KindInternal          = "internal" // retry
)

// ErrorResponse is the body of every status other than 200.
type ErrorResponse struct {
	Error string `json:"error"`
	Kind  string `json:"kind"`
}

// BeginResponse answers a begin, whose request has no body.
//
// A refusal with KindComponentHeld carries a Retry-After header. It can be
// transient: a run counts as finished only once pipeline-observer has recorded
// it, which may be a moment after its pods are gone. The gateway repeats the
// begin with a backoff for up to 5 minutes before it fails.
//
//   - AlreadyCommitted set: the gateway refuses reads and writes; nothing else
//     is set.
//   - Recover set: the gateway carries that intent out, completes it with this
//     response's epoch, which ends that epoch, and begins again. The second begin
//     returns the resulting checkpoints, or AlreadyCommitted when the intent was
//     of this same run.
//   - Neither: the component runs from Checkpoints and State.
type BeginResponse struct {
	// Epoch identifies this attempt in the calls that follow. It is 0 for a
	// preview.
	Epoch int64 `json:"epoch"`
	// Checkpoints holds the inputs read before, by input name (alias, else
	// table name). A checkpoint counts only while the table still has its UUID.
	Checkpoints map[string]Checkpoint `json:"checkpoints"`
	// State is the component's own key-value state, a JSON object.
	State json.RawMessage `json:"state"`
	// FullRefresh asks to ignore Checkpoints and State: the run was triggered
	// with `trigger --full-refresh`.
	FullRefresh      bool            `json:"full_refresh"`
	Preview          bool            `json:"preview"`
	AlreadyCommitted *CommitRecord   `json:"already_committed,omitempty"`
	Recover          *PreparedIntent `json:"recover,omitempty"`
}

// Checkpoint is the last snapshot of an input table a component consumed.
type Checkpoint struct {
	Table     string    `json:"table"` // <bucket>.<table>
	TableUUID uuid.UUID `json:"table_uuid"`
	// SnapshotID is 0 when the table had none: nothing of it was consumed.
	SnapshotID int64 `json:"snapshot_id,string" required:"true"`
}

// PrepareRequest stores Intent as the commit of this attempt. Repeating it with
// the same epoch and intent returns the same response.
type PrepareRequest struct {
	Epoch int64 `json:"epoch"`
	// Intent is required. One without tables is a commit too: it advances the
	// inputs and the state it has, if any, and counts as the run's commit.
	Intent *Intent `json:"intent"`
}

// PrepareResponse answers a prepare.
type PrepareResponse struct {
	IntentID   uuid.UUID         `json:"intent_id"`
	Epoch      int64             `json:"epoch"`
	CommitKeys map[string]string `json:"commit_keys"` // as in PreparedIntent
}

// PreparedIntent is a stored intent.
type PreparedIntent struct {
	IntentID uuid.UUID `json:"intent_id"`
	RunID    uuid.UUID `json:"run_id"` // the run that prepared it
	Epoch    int64     `json:"epoch"`  // the epoch it was prepared under
	// CommitKeys holds, by <bucket>.<table>, the key the table's snapshot
	// summary carries once the intent is committed there.
	CommitKeys map[string]string `json:"commit_keys"`
	Intent     Intent            `json:"intent"`
}

// Intent says everything needed to make a component's commit, without the
// pipeline document.
type Intent struct {
	// Inputs are the `new` inputs that were read to the end. An input that was
	// not opened is left out and keeps its checkpoint.
	Inputs []InputRange `json:"inputs,omitempty"`
	// State replaces the component's state; empty keeps it.
	State  json.RawMessage `json:"state,omitempty"`
	Tables []TableIntent   `json:"tables,omitempty"`
}

// InputRange is what was read of one input.
type InputRange struct {
	Name      string    `json:"name"`
	Table     string    `json:"table"` // <bucket>.<table>
	TableUUID uuid.UUID `json:"table_uuid"`
	// FromSnapshotID is exclusive; 0 means the whole table was read.
	FromSnapshotID int64 `json:"from_snapshot_id,string,omitempty"`
	// ToSnapshotID is 0 for a table that has no snapshot, which has no rows.
	ToSnapshotID int64 `json:"to_snapshot_id,string" required:"true"`
}

// TableIntent is the one commit of an output table.
type TableIntent struct {
	Namespace string    `json:"namespace"`
	Table     string    `json:"table"`
	TableUUID uuid.UUID `json:"table_uuid"`

	Mode     string   `json:"mode"` // append, replace, replace_partitions or upsert
	Key      []string `json:"key,omitempty"`
	Strategy string   `json:"strategy,omitempty"` // of an upsert

	// The layout the files were written against. The spec and the sort order
	// are in Iceberg's JSON form. A replace changes the table to the parts the
	// output declares.
	SchemaID      int             `json:"schema_id" required:"true"`
	PartitionSpec json.RawMessage `json:"partition_spec,omitempty"`
	SortOrder     json.RawMessage `json:"sort_order,omitempty"`
	DeclaresSpec  bool            `json:"declares_spec,omitempty"`
	DeclaresOrder bool            `json:"declares_order,omitempty"`

	// Files is empty, but not null, when there are none: a replace then empties
	// the table.
	Files []File `json:"files" required:"true"`
}

// Strategies of an upsert.
const (
	StrategyEqualityDelete = "equality_delete"
	StrategyCopyOnWrite    = "copy_on_write"
)

// Name returns <bucket>.<table>.
func (t *TableIntent) Name() string { return t.Namespace + "." + t.Table }

// Contents of a File.
const (
	ContentData           = "data"
	ContentEqualityDelete = "equality_delete"
	// ContentKeys is a file like an equality delete, with the keys of an upsert by
	// copy_on_write: its commit finds the rows to replace with it, and does not add
	// it to the table.
	ContentKeys = "keys"
)

// keyContents is the content of the key files of each strategy.
var keyContents = map[string]string{StrategyEqualityDelete: ContentEqualityDelete, StrategyCopyOnWrite: ContentKeys}

// File is one Parquet file of a commit.
type File struct {
	Path        string           `json:"path"`
	Content     string           `json:"content"`
	SpecID      int              `json:"spec_id" required:"true"`
	SortOrderID int              `json:"sort_order_id,omitempty"`
	Partition   []PartitionValue `json:"partition,omitempty"`
	Rows        int64            `json:"rows"`
	Bytes       int64            `json:"bytes"`
	EqualityIDs []int            `json:"equality_ids,omitempty"` // field ids of the key, of an equality delete or a key file
}

// PartitionValue is one field of a file's partition tuple.
type PartitionValue struct {
	FieldID int             `json:"field_id" required:"true"`
	Type    string          `json:"type"`                  // Iceberg type of the partition field, e.g. decimal(9,2)
	Value   json.RawMessage `json:"value" required:"true"` // Iceberg's JSON single-value form, or null
}

// CheckRequest asks, without changing anything, whether a complete of the intent
// under the epoch would be accepted now, were every table committed: the epoch
// is the component's current one and was begun by the asking run, and the intent
// is the component's, prepared and not blocked. As in a complete, the intent may
// be of an earlier epoch, which is a recovery, and the run may be finished. The
// gateway makes a catalog commit only after an OKResponse with OK set. Unlike a
// complete, a check of a completed intent is refused, with KindIntentCompleted.
type CheckRequest struct {
	Epoch    int64     `json:"epoch"`
	IntentID uuid.UUID `json:"intent_id"`
}

// CompleteRequest reports that every table of the intent is committed.
// Repeating it for a completed intent changes nothing.
type CompleteRequest struct {
	Epoch    int64         `json:"epoch"`
	IntentID uuid.UUID     `json:"intent_id"`
	Tables   []TableResult `json:"tables"` // one per table of the intent
}

// TableResult is the outcome of one table's commit.
type TableResult struct {
	Table string `json:"table"` // <bucket>.<table>
	// SnapshotID is the snapshot that carries the commit key. It is required for
	// a table whose intent has files. It is 0 when the commit made no snapshot,
	// as an empty replace of an empty table does.
	SnapshotID int64 `json:"snapshot_id,string,omitempty"`
	Files      int64 `json:"files"`
	Rows       int64 `json:"rows"`
}

// CommitRecord is the stored result of a completed intent.
type CommitRecord struct {
	IntentID uuid.UUID     `json:"intent_id"`
	Inputs   []InputRange  `json:"inputs,omitempty"`
	Tables   []TableResult `json:"tables"`
}

// BlockRequest reports that the intent cannot be carried out.
type BlockRequest struct {
	Epoch    int64     `json:"epoch"`
	IntentID uuid.UUID `json:"intent_id"`
	Reason   string    `json:"reason"`
}

// UnresolvedRequest asks whether an unresolved intent, of any pipeline of the
// run's project, writes a table that the component declares as an output.
type UnresolvedRequest struct {
	Namespace string `json:"namespace"`
	Table     string `json:"table"`
}

// UnresolvedResponse says whether files and snapshots of the table may be
// deleted. An answer that does not say so means no.
type UnresolvedResponse struct {
	Clear bool   `json:"clear"`
	State string `json:"state,omitempty"` // when not clear: TablePrepared or TableBlocked
}

// States of a table with unresolved intents. TableBlocked: one of them waits for
// an operator to abandon it.
const (
	TablePrepared = "prepared"
	TableBlocked  = "blocked"
)

// OKResponse answers check, complete and block.
type OKResponse struct {
	OK bool `json:"ok"`
}

// CommitKey derives the key a table's snapshot summary carries for an intent.
func CommitKey(intentID uuid.UUID, table string) string {
	sum := sha256.Sum256([]byte(intentID.String() + "/" + table))
	return hex.EncodeToString(sum[:])
}

// NewPreparedIntent returns the stored form of in with its commit keys.
func NewPreparedIntent(id, runID uuid.UUID, epoch int64, in Intent) *PreparedIntent {
	p := &PreparedIntent{IntentID: id, RunID: runID, Epoch: epoch, CommitKeys: map[string]string{}, Intent: in}
	for i := range in.Tables {
		name := in.Tables[i].Name()
		p.CommitKeys[name] = CommitKey(id, name)
	}
	return p
}

// Decode reads the single JSON value in r, a message of this package, into v.
// It rejects unknown, misspelled and repeated fields, a null for a number or for
// the files of a table, the absence of a field tagged as required, whose zero value means something, and,
// before it allocates
// them, more list entries than the limits allow (ErrTooLarge). It holds all of r
// in memory; the caller bounds that.
func Decode(r io.Reader, v any) error {
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if !utf8.Valid(data) {
		return errors.New("not valid UTF-8")
	}
	if err := scan(data, v); err != nil {
		return err
	}
	return json.Unmarshal(data, v)
}

// Validate reports the first thing that makes in unusable for a commit. An
// intent that lacks something must be neither stored nor carried out: its
// commit would fail as if the table had changed, and block the component.
func (in *Intent) Validate() error {
	if err := in.checkCounts(); err != nil {
		return err
	}
	seen := map[string]bool{}
	for i, r := range in.Inputs {
		if err := r.validate(); err != nil {
			return fmt.Errorf("inputs[%d]: %w", i, err)
		}
		if seen[r.Name] {
			return fmt.Errorf("inputs[%d]: input %q is listed twice", i, r.Name)
		}
		seen[r.Name] = true
	}
	if len(in.State) > 0 {
		if len(in.State) > MaxStateBytes {
			return fmt.Errorf("state: %d bytes, the limit is %d", len(in.State), MaxStateBytes)
		}
		if !isObject(in.State) {
			return errors.New("state: must be a JSON object")
		}
		if err := checkDepth("state", in.State); err != nil {
			return err
		}
	}
	clear(seen)
	for i := range in.Tables {
		t := &in.Tables[i]
		if err := t.validate(); err != nil {
			return fmt.Errorf("tables[%d]: %w", i, err)
		}
		if seen[t.Name()] {
			return fmt.Errorf("tables[%d]: table %q is listed twice", i, t.Name())
		}
		seen[t.Name()] = true
	}
	return nil
}

func (t *TableIntent) validate() error {
	if t.Namespace == "" || t.Table == "" || t.TableUUID == uuid.Nil {
		return errors.New("namespace, table and table_uuid are required")
	}
	if err := checkNames(t.Name(), ""); err != nil {
		return err
	}
	if err := checkText("strategy", t.Strategy, MaxNameBytes); err != nil {
		return err
	}
	for i, c := range t.Key {
		if c == "" {
			return fmt.Errorf("key[%d]: is empty", i)
		}
		if err := checkText(fmt.Sprintf("key[%d]", i), c, MaxNameBytes); err != nil {
			return err
		}
	}
	if !slices.Contains([]string{"append", "replace", "replace_partitions", "upsert"}, t.Mode) {
		return fmt.Errorf("unknown mode %q", t.Mode)
	}
	if t.Mode == "upsert" && len(t.Key) == 0 {
		return errors.New("an upsert needs a key")
	}
	if err := t.checkUpsert(); err != nil {
		return err
	}
	if t.SchemaID < 0 {
		return fmt.Errorf("schema_id: %d is negative", t.SchemaID)
	}
	if (t.DeclaresSpec || t.DeclaresOrder) && (len(t.PartitionSpec) == 0 || len(t.SortOrder) == 0) {
		return errors.New("a declared layout needs partition_spec and sort_order")
	}
	if len(t.PartitionSpec) > 0 && !isObject(t.PartitionSpec) || len(t.SortOrder) > 0 && !isObject(t.SortOrder) {
		return errors.New("partition_spec and sort_order must be JSON objects")
	}
	if err := checkDepth("partition_spec", t.PartitionSpec); err != nil {
		return err
	}
	if err := checkDepth("sort_order", t.SortOrder); err != nil {
		return err
	}
	if t.Files == nil {
		return errors.New("files is required, [] when there are none")
	}
	for i, f := range t.Files {
		switch {
		case f.Path == "":
			return fmt.Errorf("files[%d]: path is required", i)
		case !slices.Contains([]string{ContentData, ContentEqualityDelete, ContentKeys}, f.Content):
			return fmt.Errorf("files[%d]: unknown content %q", i, f.Content)
		case (f.Content != ContentData) != (len(f.EqualityIDs) > 0):
			return fmt.Errorf("files[%d]: equality_ids belong to equality deletes and keys, which need them", i)
		case f.Content != ContentData && f.Content != keyContents[t.Strategy]:
			return fmt.Errorf("files[%d]: content %q does not belong to an upsert with strategy %q", i, f.Content, t.Strategy)
		case f.Content != ContentData && len(f.EqualityIDs) != len(t.Key):
			return fmt.Errorf("files[%d]: equality_ids must be those of the key of the upsert", i)
		case f.SpecID < 0 || f.SortOrderID < 0 || f.Rows < 0 || f.Bytes < 0:
			return fmt.Errorf("files[%d]: spec_id, sort_order_id, rows and bytes must not be negative", i)
		}
		if err := checkText("path", f.Path, MaxPathBytes); err != nil {
			return fmt.Errorf("files[%d]: %w", i, err)
		}
		for j, v := range f.Partition {
			err := checkText("type", v.Type, MaxNameBytes)
			if err == nil {
				err = checkDepth("value", v.Value)
			}
			if err != nil {
				return fmt.Errorf("files[%d]: partition[%d]: %w", i, j, err)
			}
		}
	}
	return nil
}

// checkUpsert checks the key and the strategy, and that an upsert which adds
// rows has the files with their keys: without, it would keep the old rows.
func (t *TableIntent) checkUpsert() error {
	if t.Mode != "upsert" {
		if t.Strategy != "" {
			return fmt.Errorf("strategy belongs to an upsert, not to mode %q", t.Mode)
		}
		return nil
	}
	seen := make(map[string]bool, len(t.Key))
	for i, c := range t.Key {
		if seen[c] {
			return fmt.Errorf("key[%d]: column %q is listed twice", i, c)
		}
		seen[c] = true
	}
	keys := keyContents[t.Strategy]
	if keys == "" {
		return fmt.Errorf("unknown strategy %q of an upsert", t.Strategy)
	}
	is := func(content string) func(File) bool { return func(f File) bool { return f.Content == content } }
	if len(t.Files) > 0 && !(slices.ContainsFunc(t.Files, is(ContentData)) && slices.ContainsFunc(t.Files, is(keys))) {
		return fmt.Errorf("files: an upsert by %s needs files with content %q and %q", t.Strategy, ContentData, keys)
	}
	return nil
}

// ValidateResults checks that results has exactly one entry per table of in,
// with a snapshot for each table that gets files: committing files always makes
// one. Without files it depends on the table, which the intent does not know.
func (in *Intent) ValidateResults(results []TableResult) error {
	missing := map[string]*TableIntent{}
	for i := range in.Tables {
		missing[in.Tables[i].Name()] = &in.Tables[i]
	}
	for i, r := range results {
		t := missing[r.Table]
		if t == nil {
			return fmt.Errorf("tables[%d]: %q is not a table of the intent, or is listed twice", i, r.Table)
		}
		if len(t.Files) > 0 && r.SnapshotID == 0 {
			return fmt.Errorf("tables[%d]: snapshot_id is required: the intent has files for %q", i, r.Table)
		}
		delete(missing, r.Table)
	}
	for name := range missing {
		return fmt.Errorf("tables: no result for %q", name)
	}
	return nil
}

func isObject(raw json.RawMessage) bool {
	return json.Valid(raw) && bytes.HasPrefix(bytes.TrimSpace(raw), []byte("{"))
}
