package commitproto

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func validIntent() Intent {
	return Intent{
		Inputs: []InputRange{{Name: "orders", Table: "raw.orders", TableUUID: uuid.New(), FromSnapshotID: 1, ToSnapshotID: 9007199254740993}},
		State:  json.RawMessage(`{"cursor":"a\u0000b"}`),
		Tables: []TableIntent{{
			Namespace: "mart", Table: "orders", TableUUID: uuid.New(), Mode: "append", SchemaID: 2,
			PartitionSpec: json.RawMessage(`{"spec-id":1,"fields":[]}`),
			Files: []File{{
				Path: "s3://b/x.parquet", Content: ContentData, SpecID: 1, Rows: 3, Bytes: 10,
				Partition: []PartitionValue{{FieldID: 1000, Type: "long", Value: json.RawMessage(`9007199254740993`)}, {FieldID: 1001, Type: "string", Value: json.RawMessage(`null`)}},
			}},
		}},
	}
}

func TestIntentRoundTrip(t *testing.T) {
	in := validIntent()
	want := PrepareRequest{Epoch: 3, Intent: &in}
	if err := want.Intent.Validate(); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	var got PrepareRequest
	if err := Decode(strings.NewReader(string(raw)), &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v\nwant %+v", got, want)
	}
}

func TestDecodeIsStrict(t *testing.T) {
	for _, body := range []string{``, `{"epoch":1,"nope":2}`, `{"epoch":1} {}`, `{"epoch":1} x`, `{"Epoch":1}`, `{"epoch":1,"epoch":2}`, "{\"intent_id\":\"\xff\"}"} {
		if err := Decode(strings.NewReader(body), new(CompleteRequest)); err == nil {
			t.Errorf("Decode(%q) succeeded", body)
		}
	}
}

// Ids whose absence would read as 0, which is one, are required.
func TestDecodeRequiresIDs(t *testing.T) {
	in := validIntent()
	raw, err := json.Marshal(PrepareRequest{Epoch: 1, Intent: &in})
	if err != nil {
		t.Fatal(err)
	}
	for field, value := range map[string]string{"schema_id": "2", "spec_id": "1", "field_id": "1000", "value": "9007199254740993"} {
		member := `"` + field + `":` + value
		for name, body := range map[string]string{
			"missing": strings.Replace(strings.Replace(string(raw), member+",", "", 1), ","+member, "", 1),
			"null":    strings.Replace(string(raw), member, `"`+field+`":null`, 1),
		} {
			if body == string(raw) {
				t.Fatalf("%s is not in %s", member, raw)
			}
			err := Decode(strings.NewReader(body), new(PrepareRequest))
			if name == "null" && field == "value" { // a partition's value can be null
				if err != nil {
					t.Error(err)
				}
			} else if err == nil {
				t.Errorf("%s %s: accepted", field, name)
			}
		}
	}
}

func TestIntentValidate(t *testing.T) {
	for name, c := range map[string]struct {
		change func(*Intent)
		want   string
	}{
		"input twice":         {func(in *Intent) { in.Inputs = append(in.Inputs, in.Inputs[0]) }, "listed twice"},
		"input to nothing":    {func(in *Intent) { in.Inputs[0].ToSnapshotID = 0 }, "to_snapshot_id"},
		"no files field":      {func(in *Intent) { in.Tables[0].Files = nil }, "files is required"},
		"state not an object": {func(in *Intent) { in.State = json.RawMessage(`[1]`) }, "JSON object"},
		"state too large": {func(in *Intent) {
			in.State = json.RawMessage(`{"a":"` + strings.Repeat("x", MaxStateBytes) + `"}`)
		}, "the limit is"},
		"table twice":       {func(in *Intent) { in.Tables = append(in.Tables, in.Tables[0]) }, "listed twice"},
		"input name":        {func(in *Intent) { in.Inputs[0].Name = "a\x00" }, "is invalid"},
		"input table":       {func(in *Intent) { in.Inputs[0].Table = "orders" }, "<bucket>.<table>"},
		"namespace":         {func(in *Intent) { in.Tables[0].Namespace = "ma\nrt" }, "is invalid"},
		"dotted namespace":  {func(in *Intent) { in.Tables[0].Namespace = "mart.x" }, "is invalid"},
		"table name":        {func(in *Intent) { in.Tables[0].Table = strings.Repeat("t", 129) }, "is invalid"},
		"path":              {func(in *Intent) { in.Tables[0].Files[0].Path = "s3://b/\x00" }, "control character"},
		"long path":         {func(in *Intent) { in.Tables[0].Files[0].Path = strings.Repeat("p", MaxPathBytes+1) }, "the limit is"},
		"key":               {func(in *Intent) { in.Tables[0].Key = []string{"id\x7f"} }, "control character"},
		"partition type":    {func(in *Intent) { in.Tables[0].Files[0].Partition[0].Type = "\x01" }, "control character"},
		"table without id":  {func(in *Intent) { in.Tables[0].TableUUID = uuid.Nil }, "table_uuid"},
		"unknown mode":      {func(in *Intent) { in.Tables[0].Mode = "merge" }, "unknown mode"},
		"unknown content":   {func(in *Intent) { in.Tables[0].Files[0].Content = "" }, "unknown content"},
		"upsert, no key":    {func(in *Intent) { in.Tables[0].Mode = "upsert" }, "needs a key"},
		"empty key column":  {func(in *Intent) { in.Tables[0].Key = []string{""} }, "key[0]"},
		"schema id":         {func(in *Intent) { in.Tables[0].SchemaID = -1 }, "schema_id"},
		"declared, no spec": {func(in *Intent) { in.Tables[0].DeclaresOrder = true }, "sort_order"},
		"spec id":           {func(in *Intent) { in.Tables[0].Files[0].SpecID = -1 }, "spec_id"},
		"rows":              {func(in *Intent) { in.Tables[0].Files[0].Rows = -1 }, "rows"},
		"delete, no key":    {func(in *Intent) { in.Tables[0].Files[0].Content = ContentEqualityDelete }, "equality_ids"},
		"spec not a object": {func(in *Intent) { in.Tables[0].PartitionSpec = json.RawMessage(`1`) }, "JSON objects"},
	} {
		in := validIntent()
		c.change(&in)
		if err := in.Validate(); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want %q", name, err, c.want)
		}
	}
}

func TestValidateUpsert(t *testing.T) {
	data := File{Path: "s3://b/a.parquet", Content: ContentData, Rows: 2}
	deletes := File{Path: "s3://b/d.parquet", Content: ContentEqualityDelete, Rows: 2, EqualityIDs: []int{1, 3}}
	for name, c := range map[string]struct {
		change func(*TableIntent)
		want   string // "" for a valid one
	}{
		"rows and deletes":        {func(*TableIntent) {}, ""},
		"no files":                {func(t *TableIntent) { t.Files = []File{} }, ""},
		"copy_on_write":           {func(t *TableIntent) { t.Strategy, t.Files[1].Content = StrategyCopyOnWrite, ContentKeys }, ""},
		"copy_on_write, no files": {func(t *TableIntent) { t.Strategy, t.Files = StrategyCopyOnWrite, []File{} }, ""},
		"copy_on_write, no keys":  {func(t *TableIntent) { t.Strategy, t.Files = StrategyCopyOnWrite, []File{data} }, `needs files with content "data" and "keys"`},
		"keys without ids": {func(t *TableIntent) {
			t.Strategy, t.Files[1].Content, t.Files[1].EqualityIDs = StrategyCopyOnWrite, ContentKeys, nil
		}, "equality_ids belong to"},
		"no strategy":              {func(t *TableIntent) { t.Strategy = "" }, "unknown strategy"},
		"unknown strategy":         {func(t *TableIntent) { t.Strategy = "merge" }, "unknown strategy"},
		"column twice":             {func(t *TableIntent) { t.Key = []string{"id", "id"} }, "listed twice"},
		"other mode":               {func(t *TableIntent) { t.Mode = "append" }, "strategy belongs to an upsert"},
		"no deletes":               {func(t *TableIntent) { t.Files = []File{data} }, `needs files with content "data" and "equality_delete"`},
		"only deletes":             {func(t *TableIntent) { t.Files = []File{deletes} }, `needs files with content "data" and "equality_delete"`},
		"part of the key":          {func(t *TableIntent) { t.Files[1].EqualityIDs = []int{1} }, "equality_ids must be those of the key"},
		"deletes of copy_on_write": {func(t *TableIntent) { t.Strategy = StrategyCopyOnWrite }, `needs files with content "data" and "keys"`},
		"both of copy_on_write": {func(t *TableIntent) {
			keys := deletes
			keys.Content = ContentKeys
			t.Strategy, t.Files = StrategyCopyOnWrite, append(t.Files, keys)
		}, `content "equality_delete" does not belong`},
		"keys of equality_delete": {func(t *TableIntent) {
			keys := deletes
			keys.Content = ContentKeys
			t.Files = append(t.Files, keys)
		}, `content "keys" does not belong`},
	} {
		in := validIntent()
		in.Tables[0].Mode, in.Tables[0].Key, in.Tables[0].Strategy = "upsert", []string{"id", "day"}, StrategyEqualityDelete
		in.Tables[0].Files = []File{data, deletes}
		c.change(&in.Tables[0])
		if err := in.Validate(); c.want == "" && err != nil || c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)) {
			t.Errorf("%s: err = %v, want %q", name, err, c.want)
		}
	}
}

// Files that are not told are not no files: a replace would empty the table.
func TestFilesAreRequired(t *testing.T) {
	in := validIntent()
	in.Tables[0].Mode, in.Tables[0].Files = "replace", []File{}
	raw, err := json.Marshal(PrepareRequest{Epoch: 1, Intent: &in})
	if err != nil {
		t.Fatal(err)
	}
	const none = `"files":[]`
	if !strings.Contains(string(raw), none) {
		t.Fatalf("%s has no %s", raw, none)
	}
	for body, ok := range map[string]bool{
		string(raw): true,
		strings.Replace(string(raw), ","+none, "", 1):         false,
		strings.Replace(string(raw), none, `"files":null`, 1): false,
	} {
		var got PrepareRequest
		err := Decode(strings.NewReader(body), &got)
		if (err == nil) != ok {
			t.Errorf("Decode(%s) = %v", body, err)
		}
		if ok && got.Intent.Validate() != nil {
			t.Errorf("Validate = %v", got.Intent.Validate())
		}
	}
}

// A table that exists without a snapshot is a position: nothing of it was read.
func TestInputWithoutSnapshot(t *testing.T) {
	in := validIntent()
	in.Inputs[0].FromSnapshotID, in.Inputs[0].ToSnapshotID = 0, 0
	if err := in.Validate(); err != nil {
		t.Error(err)
	}
	raw, err := json.Marshal(PrepareRequest{Epoch: 1, Intent: &in})
	if err != nil {
		t.Fatal(err)
	}
	var got PrepareRequest
	if err := Decode(strings.NewReader(string(raw)), &got); err != nil || !reflect.DeepEqual(got.Intent, &in) {
		t.Errorf("round trip = %+v, %v", got.Intent, err)
	}
	const zero = `,"to_snapshot_id":"0"`
	if body := strings.Replace(string(raw), zero, "", 1); body == string(raw) || Decode(strings.NewReader(body), &got) == nil {
		t.Errorf("a missing to_snapshot_id reads as no snapshot: %s", body)
	}
	begin := `{"epoch":1,"checkpoints":{"a":{"table":"raw.a","table_uuid":"aaaaaaaa-0000-0000-0000-000000000001"}}}`
	if err := Decode(strings.NewReader(begin), new(BeginResponse)); err == nil {
		t.Error("a checkpoint without snapshot_id is accepted")
	}
}

func TestValidateResults(t *testing.T) {
	in := validIntent()
	ok, none := TableResult{Table: "mart.orders", SnapshotID: 1}, TableResult{Table: "mart.orders"}
	if err := in.ValidateResults([]TableResult{ok}); err != nil {
		t.Error(err)
	}
	for _, bad := range [][]TableResult{nil, {ok, ok}, {none}, {{Table: "mart.other", SnapshotID: 1}}, {ok, {Table: "mart.other", SnapshotID: 1}}} {
		if in.ValidateResults(bad) == nil {
			t.Errorf("ValidateResults(%+v) succeeded", bad)
		}
	}
	// An empty replace of an empty table makes no snapshot.
	in.Tables[0].Mode, in.Tables[0].Files = "replace", nil
	for _, r := range []TableResult{ok, none} {
		if err := in.ValidateResults([]TableResult{r}); err != nil {
			t.Errorf("a table without files: %v", err)
		}
	}
}

// nested returns a JSON object whose innermost value is levels below it.
func nested(levels int) json.RawMessage {
	return json.RawMessage(`{"a":` + strings.Repeat("[", levels-1) + "1" + strings.Repeat("]", levels-1) + `}`)
}

// A value kept as JSON nests as deep in a message that returns it as in the
// prepare that stored it.
func TestNestingLimit(t *testing.T) {
	for name, set := range map[string]func(*Intent, json.RawMessage){
		"state":           func(in *Intent, v json.RawMessage) { in.State = v },
		"partition spec":  func(in *Intent, v json.RawMessage) { in.Tables[0].PartitionSpec = v },
		"sort order":      func(in *Intent, v json.RawMessage) { in.Tables[0].SortOrder = v },
		"partition value": func(in *Intent, v json.RawMessage) { in.Tables[0].Files[0].Partition[0].Value = v },
	} {
		for levels, ok := range map[int]bool{maxDepth: true, maxDepth + 1: false} {
			in := validIntent()
			set(&in, nested(levels))
			if err := in.Validate(); (err == nil) != ok {
				t.Errorf("%s, %d levels: Validate: %v", name, levels, err)
			}
			for _, msg := range []any{
				&PrepareRequest{Epoch: 1, Intent: &in},
				&BeginResponse{Epoch: 2, State: in.State, Recover: NewPreparedIntent(uuid.New(), uuid.New(), 1, in)},
			} {
				raw, err := json.Marshal(msg)
				if err != nil {
					t.Fatal(err)
				}
				got := reflect.New(reflect.TypeOf(msg).Elem()).Interface()
				if err := Decode(strings.NewReader(string(raw)), got); (err == nil) != ok {
					t.Errorf("%s, %d levels: Decode of %T: %v", name, levels, msg, err)
				}
			}
		}
	}
}

// Each body is below MaxPrepareBytes and holds more entries than allowed.
func TestDecodeBoundsEntries(t *testing.T) {
	list := func(item string, n int) string {
		return "[" + strings.TrimSuffix(strings.Repeat(item+",", n), ",") + "]"
	}
	intent := func(s string) string { return `{"epoch":1,"intent":{` + s + `}}` }
	for name, c := range map[string]struct {
		body  func(n int) string
		limit int
	}{
		"tables": {func(n int) string { return intent(`"tables":` + list(`{"schema_id":0,"files":[]}`, n)) }, MaxTables},
		"inputs": {func(n int) string { return intent(`"inputs":` + list("null", n)) }, MaxInputs},
		"files": {func(n int) string {
			return intent(`"tables":[{"schema_id":0,"files":[{"spec_id":0}]},{"schema_id":0,"files":` + list(`{"spec_id":0}`, n-1) + `}]`)
		}, MaxFiles},
		"partition values": {func(n int) string {
			return intent(`"tables":[{"schema_id":0,"files":[{"spec_id":0,"partition":` + list(`{"field_id":1,"value":1}`, n) + `}]}]`)
		}, MaxPartitionValues},
		"equality ids": {func(n int) string {
			return intent(`"tables":[{"schema_id":0,"files":[{"spec_id":0,"equality_ids":` + list("1", n) + `}]}]`)
		}, MaxEqualityIDs},
		"key columns": {func(n int) string { return intent(`"tables":[{"schema_id":0,"files":[],"key":` + list(`""`, n) + `}]`) }, MaxKeyColumns},
	} {
		if err := Decode(strings.NewReader(c.body(c.limit)), new(PrepareRequest)); err != nil {
			t.Errorf("%s: at the limit: %v", name, err)
		}
		req := new(PrepareRequest)
		err := Decode(strings.NewReader(c.body(c.limit+1)), req)
		if !errors.Is(err, ErrTooLarge) || !strings.Contains(err.Error(), name) || req.Intent != nil {
			t.Errorf("%s: over the limit: err = %v, decoded %t", name, err, req.Intent != nil)
		}
	}
	deep := intent(`"state":{"a":` + strings.Repeat("[", 10_000) + strings.Repeat("]", 10_000) + `}`)
	if err := Decode(strings.NewReader(deep), new(PrepareRequest)); err == nil {
		t.Error("a deeply nested state was accepted")
	}
	results := `{"tables":` + list("{}", MaxTables+1) + `}`
	if err := Decode(strings.NewReader(results), new(CompleteRequest)); !errors.Is(err, ErrTooLarge) {
		t.Errorf("results: err = %v", err)
	}
}

func TestValidateBoundsEntries(t *testing.T) {
	in := validIntent()
	in.Tables[0].Files = make([]File, MaxFiles+1)
	if err := in.Validate(); !errors.Is(err, ErrTooLarge) {
		t.Errorf("err = %v", err)
	}
}
