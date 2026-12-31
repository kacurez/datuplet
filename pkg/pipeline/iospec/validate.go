package iospec

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// Finding is a single validation problem. It has the fields of
// validate.Finding, so that package can convert it directly; importing it
// here would be a cycle (validate imports the CRD types and the config
// package, which use these entries).
type Finding struct {
	Path     string `json:"path"`
	Message  string `json:"message"`
	Severity string `json:"severity"` // "error" | "warning"
}

const (
	severityError   = "error"
	severityWarning = "warning"
)

func errorf(path, format string, args ...any) Finding {
	return Finding{Path: path, Message: fmt.Sprintf(format, args...), Severity: severityError}
}

func warningf(path, format string, args ...any) Finding {
	return Finding{Path: path, Message: fmt.Sprintf(format, args...), Severity: severityWarning}
}

var (
	// bucketNameRegex: lowercase alphanumeric and hyphens, 3-63 characters,
	// starting and ending with an alphanumeric.
	bucketNameRegex = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$`)

	// tableNameRegex applies to table names and aliases. Every name it admits
	// is a valid identifier of the storage API (pkg/pipelineapi/storage).
	tableNameRegex = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,127}$`)
)

// mode is a designed mode. One that is not available is rejected until the
// change that implements it flips the flag.
type mode struct {
	name      string
	available bool
}

var (
	readModes = []mode{
		{ReadModeAll, true},
		{ReadModeWindow, true},
		{ReadModeNew, true},
	}
	writeModes = []mode{
		{WriteModeAppend, true},
		{WriteModeReplace, true},
		{WriteModeReplacePartitions, true},
		{WriteModeUpsert, true},
	}
)

const supportedTransforms = "identity, year, month, day, hour, void, bucket[N], truncate[W]"

var validColumnTypes = map[string]bool{
	"int":         true,
	"long":        true,
	"float":       true,
	"double":      true,
	"boolean":     true,
	"string":      true,
	"variant":     true,
	"date":        true,
	"timestamp":   true,
	"timestamptz": true,
}

// transformSources reports whether Iceberg applies a transform of the given
// kind ("time", "identity", "bucket", "truncate" or "void") to a column type.
func transformSources(kind, columnType string) bool {
	switch kind {
	case "time":
		return columnType == "date" || columnType == "timestamp" || columnType == "timestamptz"
	case "bucket":
		switch columnType {
		case "int", "long", "string", "date", "timestamp", "timestamptz":
			return true
		}
		return false
	case "truncate":
		return columnType == "int" || columnType == "long" || columnType == "string"
	case "identity":
		return columnType != "variant"
	}
	return true
}

// ValidateInputs checks a component's input entries. path is the path of the
// list, e.g. "stages[0].components[1].inputs"; findings are reported under it.
func ValidateInputs(path string, inputs []Input) []Finding {
	var findings []Finding
	refs := make([]ref, len(inputs))
	for i := range inputs {
		in := &inputs[i]
		p := fmt.Sprintf("%s[%d]", path, i)
		refs[i] = ref{path: p, table: in.Table, bucket: in.Bucket, alias: in.Alias}
		findings = append(findings, validateRef(refs[i])...)
		findings = append(findings, validateMode(p, "read.mode", in.ReadMode(), readModes)...)
		if !in.IsBucket() {
			findings = append(findings, validateWindow(p+".read", in.Read, in.ReadMode())...)
			findings = append(findings, validateOnRewrite(p+".read", in.Read, in.ReadMode())...)
		} else if in.Read != nil {
			findings = append(findings, errorf(p+".read", "read belongs to table entries, not to bucket entries"))
		}
	}
	return append(findings, validateUnique(refs, false)...)
}

// ValidateOutputs checks a component's output entries. path is the path of
// the list, as in ValidateInputs.
func ValidateOutputs(path string, outputs []Output) []Finding {
	var findings []Finding
	refs := make([]ref, len(outputs))
	for i := range outputs {
		out := &outputs[i]
		p := fmt.Sprintf("%s[%d]", path, i)
		refs[i] = ref{path: p, table: out.Table, bucket: out.Bucket, alias: out.Alias}
		findings = append(findings, validateRef(refs[i])...)
		findings = append(findings, validateMode(p, "write.mode", out.WriteMode(), writeModes)...)
		findings = append(findings, validateUpsert(p, out)...)
		if out.IsBucket() && len(out.PartitionBy) > 0 {
			findings = append(findings, errorf(p+".partitionBy", "partitionBy belongs to table entries, not to bucket entries"))
		}
		if out.IsBucket() && len(out.ClusterBy) > 0 {
			findings = append(findings, errorf(p+".clusterBy", "clusterBy belongs to table entries, not to bucket entries"))
		}
		if out.IsBucket() && len(out.Columns) > 0 {
			findings = append(findings, errorf(p+".columns", "columns belongs to table entries, not to bucket entries"))
		}
		if out.WriteMode() == WriteModeReplacePartitions {
			if out.IsBucket() {
				findings = append(findings, errorf(p+".write.mode", "write.mode replace_partitions belongs to table entries: it needs partitionBy"))
			} else if !out.DeclaresPartitions() {
				findings = append(findings, errorf(p+".partitionBy", "write.mode replace_partitions needs partitionBy with at least one field that is not void"))
			}
		}
		findings = append(findings, validatePartitionBy(p+".partitionBy", out.PartitionBy, out.Columns)...)
		findings = append(findings, validateClusterBy(p+".clusterBy", out.ClusterBy, out.Columns)...)
		findings = append(findings, validateColumns(p+".columns", out.Columns)...)
	}
	return append(findings, validateUnique(refs, true)...)
}

// validateUpsert checks write.key and write.strategy, which belong to mode
// upsert. path is the path of the entry.
func validateUpsert(path string, out *Output) []Finding {
	w := out.Write
	if w == nil {
		return nil
	}
	var findings []Finding
	if out.WriteMode() != WriteModeUpsert {
		if w.Key != nil {
			findings = append(findings, errorf(path+".write.key", "write.key belongs to write.mode upsert"))
		}
		if w.Strategy != "" {
			findings = append(findings, errorf(path+".write.strategy", "write.strategy belongs to write.mode upsert"))
		}
		return findings
	}
	switch out.Strategy() {
	case StrategyEqualityDelete:
	case StrategyCopyOnWrite:
		findings = append(findings, errorf(path+".write.strategy", "write.strategy copy_on_write is not available yet; use equality_delete")) // delete this line when copy_on_write is implemented
	default:
		findings = append(findings, errorf(path+".write.strategy", "invalid write.strategy %q (supported: %s, %s)", w.Strategy, StrategyEqualityDelete, StrategyCopyOnWrite))
	}
	if out.IsBucket() {
		return append(findings, errorf(path+".write.mode", "write.mode upsert belongs to table entries: write.key names the columns of one table"))
	}
	if len(w.Key) == 0 {
		return append(findings, errorf(path+".write.key", "write.mode upsert needs write.key, the columns that identify a row"))
	}
	for i, name := range w.Key {
		p := fmt.Sprintf("%s.write.key[%d]", path, i)
		declared := slices.IndexFunc(out.Columns, func(c Column) bool { return c.Name == name })
		switch {
		case name == "":
			findings = append(findings, errorf(p, "column is required"))
		case !topLevelColumnRegex.MatchString(name):
			findings = append(findings, errorf(p, "key column %q must be a top-level column, without dots", name))
		case slices.Contains(w.Key[:i], name):
			findings = append(findings, errorf(p, "duplicate key column %q", name))
		case len(out.Columns) > 0 && declared < 0:
			findings = append(findings, errorf(p, "key column %q is not in columns", name))
		case declared >= 0 && slices.Contains([]string{"float", "double", "variant"}, out.Columns[declared].Type):
			findings = append(findings, errorf(p, "column %q of type %s cannot be in write.key: use int, long, string, boolean, date or timestamp columns", name, out.Columns[declared].Type))
		}
	}
	// An equality delete applies to its own partition only.
	var missing []string
	for _, f := range out.PartitionBy {
		if f.Column != "" && f.EffectiveTransform() != "void" && !slices.Contains(w.Key, f.Column) && !slices.Contains(missing, f.Column) {
			missing = append(missing, f.Column)
		}
	}
	if len(missing) > 0 {
		findings = append(findings, errorf(path+".write.key", "write.key must have the partitionBy columns (missing: %s): a row that moved to another partition would exist twice", strings.Join(missing, ", ")))
	}
	return findings
}

// ValidateComponent checks a component's input entries against its output
// entries. path is the path of the component.
func ValidateComponent(path string, inputs []Input, outputs []Output) []Finding {
	return append(validateIncrement(path, inputs, outputs), validateWindowOutputs(path, inputs, outputs)...)
}

// validateIncrement checks a component that has an input in mode new. It must
// spell out every mode: a defaulted replace would wipe what earlier increments
// wrote, and a defaulted read all would read a table again in every run.
func validateIncrement(path string, inputs []Input, outputs []Output) []Finding {
	isNew := func(in Input) bool { return in.ReadMode() == ReadModeNew }
	if !slices.ContainsFunc(inputs, isNew) {
		return nil
	}
	allNew := !slices.ContainsFunc(inputs, func(in Input) bool { return !isNew(in) })
	var findings []Finding
	for i := range inputs {
		if in := &inputs[i]; !in.IsBucket() && !in.ModeExplicit() {
			findings = append(findings, errorf(fmt.Sprintf("%s.inputs[%d].read.mode", path, i),
				"read.mode is required: a component with an input in read.mode new must set the mode of every table it reads"))
		}
	}
	for i := range outputs {
		p := fmt.Sprintf("%s.outputs[%d].write.mode", path, i)
		switch out := &outputs[i]; {
		case !out.ModeExplicit():
			findings = append(findings, errorf(p,
				"write.mode is required: a component with an input in read.mode new must set the mode of every output"))
		case allNew && out.WriteMode() == WriteModeReplacePartitions:
			findings = append(findings, errorf(p,
				"write.mode replace_partitions needs an input that reads whole partitions: with read.mode new on every input, a partition would keep only the new rows"))
		}
	}
	return findings
}

// validateWindowOutputs checks the outputs of a component that reads windows.
//
// replace_partitions replaces whole partitions, so the window that feeds it
// must cover every partition it touches: the start of the window is rounded to
// a day or an hour, and a partition coarser than that can begin before it. One
// without a time field (bucket[4](id)) has rows of every age. That the time
// field is the window column cannot be checked, because the component may
// rename columns; different names are a warning.
func validateWindowOutputs(path string, inputs []Input, outputs []Output) []Finding {
	unit := "" // the finest one: h if any window is in hours
	var columns []string
	for i := range inputs {
		in := &inputs[i]
		if in.ReadMode() != ReadModeWindow {
			continue
		}
		if in.Read.Column != "" && !slices.Contains(columns, in.Read.Column) {
			columns = append(columns, in.Read.Column)
		}
		if m := lastRegex.FindStringSubmatch(in.Read.Last); m != nil && unit != "h" {
			unit = m[2]
		}
	}
	if unit == "" {
		return nil
	}
	windowIn := map[string]string{"d": "days", "h": "hours"}[unit]
	tooCoarse := map[string]string{"year": "yearly", "month": "monthly"}
	aligned, needs := []string{"day", "hour"}, "a day or hour"
	if unit == "h" {
		tooCoarse["day"] = "daily"
		aligned, needs = []string{"hour"}, "an hour"
	}
	var findings []Finding
	for i := range outputs {
		out := &outputs[i]
		// ValidateOutputs reports a replace_partitions output without partitions.
		if out.WriteMode() != WriteModeReplacePartitions || !out.DeclaresPartitions() {
			continue
		}
		coarse, first := false, -1 // first is the first time field aligned with the window
		var timeColumns []string
		for j, f := range out.PartitionBy {
			if slices.Contains(aligned, f.EffectiveTransform()) {
				if first < 0 {
					first = j
				}
				timeColumns = append(timeColumns, f.Column)
			}
			if partitions, bad := tooCoarse[f.EffectiveTransform()]; bad {
				coarse = true
				findings = append(findings, errorf(fmt.Sprintf("%s.outputs[%d].partitionBy[%d].transform", path, i, j),
					"a window in %s cannot safely replace %s partitions: the first one can begin before the window, and its older rows would be lost", windowIn, partitions))
			}
		}
		switch {
		case coarse:
			continue
		case first < 0:
			findings = append(findings, errorf(fmt.Sprintf("%s.outputs[%d].partitionBy", path, i),
				"write.mode replace_partitions with a window in %s needs %s partition field on the window column: a partition must be time-aligned with the window, or its rows older than the window would be lost", windowIn, needs))
			continue
		}
		for _, c := range columns {
			if !slices.Contains(timeColumns, c) {
				y := timeColumns[0]
				findings = append(findings, warningf(fmt.Sprintf("%s.outputs[%d].partitionBy[%d].column", path, i, first),
					"window column %s, partition time column %s: make sure %s is derived from %s", c, y, y, c))
			}
		}
	}
	return findings
}

// ref is what an input and an output entry have in common.
type ref struct {
	path, table, bucket, alias string
}

func validateRef(r ref) []Finding {
	var findings []Finding
	switch {
	case r.table == "" && r.bucket == "":
		findings = append(findings, errorf(r.path, "one of table or bucket is required"))
	case r.table != "" && r.bucket != "":
		findings = append(findings, errorf(r.path, "table and bucket are mutually exclusive"))
	case r.bucket != "":
		if msg := bucketNameError(r.bucket); msg != "" {
			findings = append(findings, errorf(r.path+".bucket", "%s", msg))
		}
		if r.alias != "" {
			findings = append(findings, errorf(r.path+".alias", "alias belongs to table entries, not to bucket entries"))
		}
	default:
		bucket, table, ok := strings.Cut(r.table, ".")
		if !ok {
			findings = append(findings, errorf(r.path+".table", "table %q must be <bucket>.<table>", r.table))
			break
		}
		if msg := bucketNameError(bucket); msg != "" {
			findings = append(findings, errorf(r.path+".table", "%s", msg))
		}
		if table == "" {
			findings = append(findings, errorf(r.path+".table", "table name is required"))
		} else if !tableNameRegex.MatchString(table) {
			findings = append(findings, errorf(r.path+".table", "table name %q is invalid: must match %s", table, tableNameRegex))
		}
	}
	if r.alias != "" && !tableNameRegex.MatchString(r.alias) {
		findings = append(findings, errorf(r.path+".alias", "alias %q is invalid: must match %s", r.alias, tableNameRegex))
	}
	return findings
}

func bucketNameError(name string) string {
	if name == "" {
		return "bucket name is required"
	}
	if strings.Contains(name, ".") {
		return fmt.Sprintf("bucket name %q cannot contain dots", name)
	}
	if !bucketNameRegex.MatchString(name) {
		return fmt.Sprintf("bucket name %q is invalid: must be lowercase alphanumeric with hyphens, 3-63 chars", name)
	}
	return ""
}

func validateMode(path, field, value string, modes []mode) []Finding {
	var available []string
	for _, m := range modes {
		if m.available {
			available = append(available, m.name)
		}
		if m.name != value {
			continue
		}
		if m.available {
			return nil
		}
		return []Finding{errorf(path+"."+field, "%s %q is not available yet", field, value)}
	}
	return []Finding{errorf(path+"."+field, "invalid %s %q (supported: %s)", field, value, strings.Join(available, ", "))}
}

// validateUnique reports repeated entries and names that could mean two
// tables, at most one finding per entry. An input table may be listed twice
// under different aliases; an output table may not. Two output tables with
// the same name in different buckets are fine: the component writes to them
// as <bucket>.<table>.
func validateUnique(refs []ref, outputs bool) []Finding {
	var findings []Finding
	for i, r := range refs {
		for j, o := range refs {
			if i == j {
				continue
			}
			if f, bad := conflict(r, o, j < i, outputs); bad {
				findings = append(findings, f)
				break
			}
		}
	}
	return findings
}

// conflict compares r with another entry o; earlier says that o comes first
// in the list, so that a symmetric conflict is reported once.
func conflict(r, o ref, earlier, outputs bool) (Finding, bool) {
	if r.bucket != "" || o.bucket != "" {
		if earlier && r.bucket == o.bucket {
			return errorf(r.path+".bucket", "bucket %q is already listed at %s", r.bucket, o.path), true
		}
		return Finding{}, false
	}
	name, other := effectiveName(r.alias, r.table), effectiveName(o.alias, o.table)
	if name == "" || other == "" {
		return Finding{}, false
	}
	switch {
	case outputs && r.table == o.table:
		if earlier {
			return errorf(r.path+".table", "table %q is already listed at %s", r.table, o.path), true
		}
	case aliasHidesTable(r, o):
		return errorf(r.path+".alias", "alias %q is the name of table %q at %s", r.alias, o.table, o.path), true
	case earlier && name == other && !aliasHidesTable(o, r):
		if r.alias != "" {
			return errorf(r.path+".alias", "name %q is already used at %s", name, o.path), true
		}
		if !outputs {
			return errorf(r.path+".table", "name %q is already used at %s; set an alias", name, o.path), true
		}
	}
	return Finding{}, false
}

// aliasHidesTable reports whether r's alias is the name of o's different table.
func aliasHidesTable(r, o ref) bool {
	return r.alias != "" && r.table != o.table && r.alias == effectiveName("", o.table)
}

// parseTransform accepts the canonical spelling of the transforms the Data
// Gateway writes, and reports whether s is year, month, day or hour.
func parseTransform(s string) (isTime, ok bool) {
	switch s {
	case "year", "month", "day", "hour":
		return true, true
	case TransformIdentity, "void":
		return false, true
	}
	width, found := strings.CutPrefix(s, "bucket[")
	if !found {
		width, found = strings.CutPrefix(s, "truncate[")
	}
	width, closed := strings.CutSuffix(width, "]")
	if !found || !closed {
		return false, false
	}
	n, err := strconv.ParseInt(width, 10, 32)
	return false, err == nil && n >= 1 && strconv.FormatInt(n, 10) == width
}

// validatePartitionBy checks the partition fields. A source column declared
// in cols must have a type its transform applies to; the type of any other
// column is known only at run time.
func validatePartitionBy(path string, fields []PartitionField, cols []Column) []Finding {
	var findings []Finding
	declared := make(map[string]string, len(cols))
	for _, c := range cols {
		if validColumnTypes[c.Type] {
			declared[c.Name] = c.Type
		}
	}
	seen := make(map[PartitionField]bool)
	timeTransform := make(map[string]string) // column -> its time transform
	for i, f := range fields {
		p := fmt.Sprintf("%s[%d]", path, i)
		f.Transform = f.EffectiveTransform()
		if f.Column == "" {
			findings = append(findings, errorf(p+".column", "column is required"))
		}
		isTime, ok := parseTransform(f.Transform)
		if !ok {
			findings = append(findings, errorf(p+".transform", "invalid transform %q (supported: %s; N and W integers 1-2147483647)", f.Transform, supportedTransforms))
		}
		if f.Column == "" || !ok {
			continue
		}
		if seen[f] {
			findings = append(findings, errorf(p, "duplicate partition field %s(%s)", f.Transform, f.Column))
		}
		seen[f] = true
		kind, _, _ := strings.Cut(f.Transform, "[")
		if isTime {
			kind = "time"
		}
		if typ, ok := declared[f.Column]; ok && (!transformSources(kind, typ) || f.Transform == "hour" && typ == "date") {
			findings = append(findings, errorf(p+".transform", "transform %s cannot be applied to column %q of type %s", f.Transform, f.Column, typ))
		}
		if isTime {
			// The gateway rejects a spec with two time transforms on a column.
			if prev, dup := timeTransform[f.Column]; dup && prev != f.Transform {
				findings = append(findings, errorf(p+".transform", "%s(%s) and %s(%s) are redundant; use one time transform per column", prev, f.Column, f.Transform, f.Column))
			}
			timeTransform[f.Column] = f.Transform
		}
	}
	return findings
}

// validateClusterBy checks the cluster columns. Whether an undeclared column
// exists and can be sorted is known only at run time.
func validateClusterBy(path string, columns []string, cols []Column) []Finding {
	var findings []Finding
	for i, name := range columns {
		p := fmt.Sprintf("%s[%d]", path, i)
		switch {
		case name == "":
			findings = append(findings, errorf(p, "column is required"))
		case !topLevelColumnRegex.MatchString(name):
			findings = append(findings, errorf(p, "cluster column %q must be a top-level column, without dots", name))
		case slices.Contains(columns[:i], name):
			findings = append(findings, errorf(p, "duplicate cluster column %q", name))
		case slices.Contains(cols, Column{Name: name, Type: "variant"}):
			findings = append(findings, errorf(p, "cannot cluster by column %q of type variant", name))
		}
	}
	return findings
}

func validateColumns(path string, cols []Column) []Finding {
	var findings []Finding
	seen := make(map[string]bool)
	for i, col := range cols {
		p := fmt.Sprintf("%s[%d]", path, i)
		if col.Name == "" {
			findings = append(findings, errorf(p+".name", "name is required"))
		} else if seen[col.Name] {
			findings = append(findings, errorf(p+".name", "duplicate column name %q", col.Name))
		}
		seen[col.Name] = true
		if !validColumnTypes[col.Type] {
			findings = append(findings, errorf(p+".type", "invalid type %q (supported: int, long, float, double, boolean, string, variant, date, timestamp, timestamptz)", col.Type))
		}
	}
	return findings
}
