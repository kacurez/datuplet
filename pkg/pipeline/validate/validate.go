// Package validate is the single source of pipeline validation. Both the
// pipeline-api save path and the kubectl/controller path decode into
// datupletv1.Pipeline and run these checks; violations are reported as
// structured Findings rather than a single joined error.
package validate

import (
	"cmp"
	"fmt"
	"slices"

	datupletv1 "github.com/datuplet/datuplet/pkg/k8s/api/v1"
	"github.com/datuplet/datuplet/pkg/lib/secrets"
	"github.com/datuplet/datuplet/pkg/pipeline/config"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/yaml"
)

// Finding is a single validation problem. The JSON tags are load-bearing:
// pipeline-api serializes these directly in a 400 response body. Only "error"
// is emitted in Phase 1; "warning" is reserved for Phase 1.5's secrets ladder.
type Finding struct {
	Path     string `json:"path"`
	Message  string `json:"message"`
	Severity string `json:"severity"` // "error" | "warning"
	// OverPolicy marks a setting above a bound of Policy, which a superadmin may
	// exceed: the save and preview routes answer 403 for it, not 400.
	OverPolicy bool `json:"-"`
}

const (
	severityError   = "error"
	severityWarning = "warning"
)

// ValidatePipeline strict-decodes YAML into a datupletv1.Pipeline and runs the
// semantic checks. The returned error is reserved for non-YAML / IO-level
// problems; strict-decode failures AND semantic violations come back as
// Findings (a strict-decode failure is a single Finding carrying the decode
// error text with an empty Path).
//
// reg resolves each component against the component registry and validates its
// config against the resolved version's JSON Schema; a nil reg skips all
// registry resolution and schema checks (the non-registry semantic checks still
// run). pol and limits are as in ValidateTyped.
func ValidatePipeline(data []byte, reg RegistryView, pol *Policy, limits *Limits) (*datupletv1.Pipeline, []Finding, error) {
	var p datupletv1.Pipeline
	if err := yaml.UnmarshalStrict(data, &p); err != nil {
		return nil, []Finding{{Path: "", Message: err.Error(), Severity: severityError}}, nil
	}
	return &p, ValidateTyped(&p, reg, pol, limits), nil
}

// ValidatePipelineDoc is the doc-shaped front door for pipeline validation
// (RFC 027 §5.4). It strict-decodes an envelope-free PipelineDoc, checks the
// pipeline name against the caller's routing context, converts to the CRD
// shape via config.DocToCR, and runs the shared semantic rules through
// ValidateTyped. The returned *datupletv1.Pipeline is the converted CR (nil
// only when the doc fails to decode at all).
//
// contextName is the name the pipeline is being saved/routed under (e.g. the
// URL path name on a PUT). The effective name — contextName when set, else the
// doc's own name — must be a DNS-1123 subdomain because it becomes a K8s
// resource name. When both a contextName and a doc name are present and
// disagree, that is an error: the doc would be stored under one name but
// referenced under another. An empty contextName (POST /validate, no routing
// name) skips the equality check.
//
// reg, pol and limits behave exactly as in ValidateTyped: a nil reg skips
// registry resolution and config-schema checks; a nil pol disables gateway-bound
// checks, nil limits the ceilings of the installation.
func ValidatePipelineDoc(raw []byte, contextName string, reg RegistryView, pol *Policy, limits *Limits) (*datupletv1.Pipeline, []Finding) {
	doc, err := config.Parse(raw)
	if err != nil {
		return nil, []Finding{{Path: "", Message: err.Error(), Severity: severityError}}
	}

	var findings []Finding

	effectiveName := contextName
	if effectiveName == "" {
		effectiveName = doc.Name
	}
	if effectiveName != "" {
		for _, msg := range validation.IsDNS1123Subdomain(effectiveName) {
			findings = append(findings, Finding{
				Path:     "name",
				Message:  fmt.Sprintf("invalid pipeline name %q: %s", effectiveName, msg),
				Severity: severityError,
			})
		}
	}
	if contextName != "" && doc.Name != "" && doc.Name != contextName {
		findings = append(findings, Finding{
			Path:     "name",
			Message:  fmt.Sprintf("name %q does not match the pipeline name %q it is being saved under", doc.Name, contextName),
			Severity: severityError,
		})
	}

	// Both checks above have run against the original body-supplied doc.Name;
	// only now do we apply the effective name so the converted CR (and the
	// metadata.name-required check in ValidateTyped) sees it, per spec §3
	// ("name" is optional in the body when the route/CLI supplies contextName).
	doc.Name = effectiveName
	cr := config.DocToCR(doc)
	findings = append(findings, ValidateTyped(cr, reg, pol, limits)...)
	return cr, findings
}

// ValidateTyped runs the semantic checks on an already-decoded Pipeline.
// Controllers that hold typed CRs (not YAML) call this directly. A nil reg
// skips registry resolution and config-schema validation (see ValidatePipeline).
//
// pol is the Phase-3 extension of the Phase-2 signature: a non-nil *Policy adds
// gateway-bounds findings (a nil *Policy disables all bound checks). Resource
// reject rules (over-max / unlisted names) run whenever reg resolves a
// component, independent of pol (RFC 026 §4.4, §4.6).
//
// limits adds an error for each setting above a ceiling of the installation. Nil
// means that the ceilings are not enforced.
func ValidateTyped(p *datupletv1.Pipeline, reg RegistryView, pol *Policy, limits *Limits) []Finding {
	if p == nil {
		return []Finding{{Path: "", Message: "pipeline is nil", Severity: severityError}}
	}

	var findings []Finding

	if p.Name == "" {
		findings = append(findings, Finding{
			Path:     "metadata.name",
			Message:  "pipeline metadata.name is required",
			Severity: severityError,
		})
	}

	if len(p.Spec.Stages) == 0 {
		findings = append(findings, Finding{
			Path:     "spec.stages",
			Message:  "pipeline must have at least one stage",
			Severity: severityError,
		})
	}

	// Buckets that earlier stages write to, for cross-stage input validation.
	availableBuckets := make(map[string]bool)

	for i := range p.Spec.Stages {
		stage := &p.Spec.Stages[i]
		if stage.Name == "" {
			findings = append(findings, Finding{
				Path:     fmt.Sprintf("stages[%d].name", i),
				Message:  fmt.Sprintf("stage %d: name is required", i),
				Severity: severityError,
			})
		}
		if len(stage.Components) == 0 {
			findings = append(findings, Finding{
				Path:     fmt.Sprintf("stages[%d].components", i),
				Message:  fmt.Sprintf("stage %s: must have at least one component", stage.Name),
				Severity: severityError,
			})
		}

		for j := range stage.Components {
			comp := &stage.Components[j]
			findings = append(findings, validateComponent(comp, i, j, availableBuckets)...)
			findings = append(findings, validateRegistry(comp, i, j, reg)...)

			// Register this component's outputs for subsequent stages.
			for k := range comp.Outputs {
				bucket, _ := comp.Outputs[k].BucketAndTable()
				availableBuckets[bucket] = true
			}
		}
	}

	// Component instance names must be unique across the whole pipeline: the
	// datuplet.io/component=<name> label identifies a component's pods within a
	// run, so duplicate names (same stage or across stages) are ambiguous.
	// Structural check — runs independent of registry wiring.
	findings = append(findings, checkUniqueComponentNames(p)...)
	findings = append(findings, checkIncrementSources(p)...)
	findings = append(findings, checkSoleWriters(p)...)
	findings = append(findings, checkUpserts(p, limits)...)

	// Secret-reference syntax validation (pkg/lib/secrets). $[name] markers are
	// restricted to component.config — we walk only that subtree per component
	// and surface whole-scalar violations with the offending path.
	for i := range p.Spec.Stages {
		stage := &p.Spec.Stages[i]
		for j := range stage.Components {
			findings = append(findings, validateSecretRefs(&stage.Components[j], i, j)...)
		}
	}

	findings = append(findings, checkRowGroupSettings(p)...)
	if limits != nil {
		findings = append(findings, checkGatewayCeilings(p, limits)...)
	}

	// Phase 3: gateway-knob bounds are enforced only when a policy is supplied.
	if pol != nil {
		findings = append(findings, checkGatewayBounds(p, pol)...)
	}

	return findings
}

// checkIncrementSources checks the inputs in read.mode new against what the
// pipeline itself writes: a table written with replace or replace_partitions is
// rewritten in every run, so its new rows can never be told. An error if an
// output entry names the table, a warning if one covers only its bucket: that
// the component writes the table is then not known.
func checkIncrementSources(p *datupletv1.Pipeline) []Finding {
	type output struct{ component, mode string }
	tables, buckets := map[string]output{}, map[string]output{}
	for _, stage := range p.Spec.Stages {
		for _, c := range stage.Components {
			if c.Component == maintenanceComponent { // its outputs are not written to
				continue
			}
			for i := range c.Outputs {
				out := &c.Outputs[i]
				switch mode := out.WriteMode(); {
				case mode != iospec.WriteModeReplace && mode != iospec.WriteModeReplacePartitions:
				case out.IsBucket():
					buckets[out.Bucket] = output{c.Name, mode}
				default:
					tables[out.Table] = output{c.Name, mode}
				}
			}
		}
	}
	var findings []Finding
	for i, stage := range p.Spec.Stages {
		for j, c := range stage.Components {
			for k := range c.Inputs {
				in := &c.Inputs[k]
				if in.ReadMode() != iospec.ReadModeNew || in.OnRewrite() == iospec.OnRewriteRebuild {
					continue
				}
				path := fmt.Sprintf("stages[%d].components[%d].inputs[%d].read.mode", i, j, k)
				bucket, _ := in.BucketAndTable()
				if out, ok := tables[in.Table]; ok {
					findings = append(findings, Finding{Path: path, Severity: severityError, Message: fmt.Sprintf(
						"component %s: read.mode new cannot read table %q, which component %s writes with write.mode %s: every run rewrites it, so its new rows cannot be told; write it with append, read it with all or window, or set read.onRewrite: rebuild",
						c.Name, in.Table, out.component, out.mode)})
				} else if out, ok := buckets[bucket]; ok {
					findings = append(findings, Finding{Path: path, Severity: severityWarning, Message: fmt.Sprintf(
						"component %s: read.mode new fails if component %s writes table %q, because its output bucket %q has write.mode %s: a table that is rewritten has no new rows that can be told",
						c.Name, out.component, in.Table, bucket, out.mode)})
				}
			}
		}
	}
	return findings
}

// checkSoleWriters checks the append outputs of the components with an input in
// read.mode new. When such a component starts over, on a full refresh or a
// rebuild, it replaces them, and with them the rows of any other component. An
// error if another one writes the same table, a warning if only a bucket entry
// says that it may.
func checkSoleWriters(p *datupletv1.Pipeline) []Finding {
	type output struct {
		component     string
		bucket, table string // table is "" for a bucket entry
	}
	var all []output
	for _, stage := range p.Spec.Stages {
		for _, c := range stage.Components {
			if c.Component == maintenanceComponent {
				continue
			}
			for i := range c.Outputs {
				bucket, table := c.Outputs[i].BucketAndTable()
				all = append(all, output{c.Name, bucket, table})
			}
		}
	}
	var findings []Finding
	for i, stage := range p.Spec.Stages {
		for j, c := range stage.Components {
			if !slices.ContainsFunc(c.Inputs, func(in iospec.Input) bool { return in.ReadMode() == iospec.ReadModeNew }) {
				continue
			}
			for k := range c.Outputs {
				out := &c.Outputs[k]
				if out.WriteMode() != iospec.WriteModeAppend {
					continue
				}
				bucket, table := out.BucketAndTable()
				other, severity := "", ""
				for _, o := range all {
					switch {
					case o.component == c.Name || o.bucket != bucket:
					case o.table == "" || table == "":
						if severity == "" {
							other, severity = o.component, severityWarning
						}
					case o.table == table && severity != severityError:
						other, severity = o.component, severityError
					}
				}
				if severity == "" {
					continue
				}
				writes := "also writes"
				if severity == severityWarning {
					writes = "may also write"
				}
				findings = append(findings, Finding{Path: fmt.Sprintf("stages[%d].components[%d].outputs[%d]", i, j, k), Severity: severity, Message: fmt.Sprintf(
					"component %s: component %s %s its append output %q: a component with an input in read.mode new replaces its append outputs when it starts over (full refresh, onRewrite: rebuild), which loses the rows of any other writer; give each its own table",
					c.Name, other, writes, cmp.Or(out.Table, out.Bucket))})
			}
		}
	}
	return findings
}

// checkUpserts warns about what the tables written with write.mode upsert mean
// for the rest of the pipeline. An equality delete upsert leaves delete files
// that only compaction removes, and every upsert rewrites its table, so a
// component cannot read it in read.mode new.
func checkUpserts(p *datupletv1.Pipeline, limits *Limits) []Finding {
	compacted := map[string]bool{}
	for _, stage := range p.Spec.Stages {
		for i := range stage.Components {
			if c := &stage.Components[i]; c.Component == maintenanceComponent && compacts(c) {
				for _, out := range c.Outputs {
					compacted[out.Table] = true
				}
			}
		}
	}
	limit := int64(iospec.DefaultMaxPendingDeleteKeys)
	if n := p.Spec.Gateway.MaxPendingDeleteKeys; n != nil && *n > 0 {
		limit = *n
	} else if limits != nil {
		limit = limits.MaxPendingDeleteKeys
	}
	var findings []Finding
	upserted := map[string]string{} // table -> the component that upserts it
	for i, stage := range p.Spec.Stages {
		for j, c := range stage.Components {
			if c.Component == maintenanceComponent {
				continue
			}
			for k := range c.Outputs {
				out := &c.Outputs[k]
				if out.WriteMode() != iospec.WriteModeUpsert || out.IsBucket() || len(out.Key()) == 0 {
					continue
				}
				upserted[out.Table] = c.Name
				if out.Strategy() == iospec.StrategyEqualityDelete && !compacted[out.Table] {
					findings = append(findings, Finding{Path: fmt.Sprintf("stages[%d].components[%d].outputs[%d].write.mode", i, j, k), Severity: severityWarning, Message: fmt.Sprintf(
						"component %s: nothing in this pipeline compacts table %q: an upsert leaves equality deletes that every read loads until compaction removes them, and past %d pending ones (gateway.maxPendingDeleteKeys) upserts are refused; add an iceberg-maintenance component that lists the table, unless another pipeline compacts it",
						c.Name, out.Table, limit)})
				}
			}
		}
	}
	for i, stage := range p.Spec.Stages {
		for j, c := range stage.Components {
			for k := range c.Inputs {
				in := &c.Inputs[k]
				by, ok := upserted[in.Table]
				if !ok || in.ReadMode() != iospec.ReadModeNew || in.OnRewrite() != iospec.OnRewriteFail {
					continue
				}
				findings = append(findings, Finding{Path: fmt.Sprintf("stages[%d].components[%d].inputs[%d].read.mode", i, j, k), Severity: severityWarning, Message: fmt.Sprintf(
					"component %s: read.mode new fails after component %s upserts into table %q: an upsert into a table with rows rewrites it, so its new rows cannot be told; set read.onRewrite: rebuild, or read it with all or window",
					c.Name, by, in.Table)})
			}
		}
	}
	return findings
}

// compacts reports whether an iceberg-maintenance component compacts its
// tables: compact.enabled is true unless the config says otherwise, and a dry
// run changes nothing.
func compacts(c *datupletv1.ComponentSpec) bool {
	cfg, err := c.ConfigMap()
	if err != nil {
		return false
	}
	compact, _ := cfg["compact"].(map[string]any)
	return compact["enabled"] != false && cfg["dry_run"] != true
}

// maintenanceComponent lists tables as outputs to maintain them.
const maintenanceComponent = "iceberg-maintenance"

// checkUniqueComponentNames flags every component instance whose name has
// already appeared earlier in the pipeline. Iteration is stage-then-component
// order so the findings are deterministic; the first occurrence of a name is
// accepted and each later occurrence is reported. Empty names are skipped —
// validateComponent already flags those as "name is required".
func checkUniqueComponentNames(p *datupletv1.Pipeline) []Finding {
	var findings []Finding
	seen := make(map[string]bool)
	for i := range p.Spec.Stages {
		stage := &p.Spec.Stages[i]
		for j := range stage.Components {
			name := stage.Components[j].Name
			if name == "" {
				continue
			}
			if seen[name] {
				findings = append(findings, Finding{
					Path:     fmt.Sprintf("stages[%d].components[%d].name", i, j),
					Message:  fmt.Sprintf("component name %q is not unique — component instance names must be unique across the whole pipeline", name),
					Severity: severityError,
				})
				continue
			}
			seen[name] = true
		}
	}
	return findings
}

// validateComponent validates a single component configuration.
func validateComponent(c *datupletv1.ComponentSpec, stageIdx, compIdx int, availableBuckets map[string]bool) []Finding {
	var findings []Finding
	base := fmt.Sprintf("stages[%d].components[%d]", stageIdx, compIdx)

	if c.Name == "" {
		findings = append(findings, Finding{
			Path:     base + ".name",
			Message:  fmt.Sprintf("stage %d, component %d: name is required", stageIdx, compIdx),
			Severity: severityError,
		})
	} else {
		for _, msg := range validation.IsDNS1123Label(c.Name) {
			findings = append(findings, Finding{
				Path:     base + ".name",
				Message:  fmt.Sprintf("stage %d, component %d: invalid component name %q: %s", stageIdx, compIdx, c.Name, msg),
				Severity: severityError,
			})
		}
	}
	if c.Component == "" {
		findings = append(findings, Finding{
			Path:     base + ".component",
			Message:  fmt.Sprintf("component %s: component is required", c.Name),
			Severity: severityError,
		})
	}

	findings = append(findings, ioFindings(c.Name, iospec.ValidateInputs(base+".inputs", c.Inputs))...)
	findings = append(findings, ioFindings(c.Name, iospec.ValidateOutputs(base+".outputs", c.Outputs))...)
	findings = append(findings, ioFindings(c.Name, iospec.ValidateComponent(base, c.Inputs, c.Outputs))...)
	if stageIdx > 0 {
		findings = append(findings, checkInputsAvailable(c, base+".inputs", availableBuckets)...)
	}

	if len(c.Inputs) == 0 && len(c.Outputs) == 0 {
		findings = append(findings, Finding{
			Path:     base,
			Message:  fmt.Sprintf("component %s: must have at least inputs or outputs defined", c.Name),
			Severity: severityError,
		})
	}

	return findings
}

// ioFindings converts entry findings, naming the component in each message.
func ioFindings(compName string, in []iospec.Finding) []Finding {
	var findings []Finding
	for _, f := range in {
		findings = append(findings, Finding{
			Path:     f.Path,
			Message:  fmt.Sprintf("component %s: %s", compName, f.Message),
			Severity: f.Severity,
		})
	}
	return findings
}

// checkInputsAvailable checks the inputs of a component after stage 0 against
// what earlier stages produce. A missing bucket is an error. A missing table
// is a warning: it is assumed to pre-exist in storage (an external table
// seeded outside this pipeline), and the run fails at read time if it does not.
func checkInputsAvailable(c *datupletv1.ComponentSpec, base string, buckets map[string]bool) []Finding {
	var findings []Finding
	for k := range c.Inputs {
		in := &c.Inputs[k]
		path := fmt.Sprintf("%s[%d]", base, k)
		if len(iospec.ValidateInputs(path, c.Inputs[k:k+1])) > 0 {
			continue // already reported
		}
		bucket, _ := in.BucketAndTable()
		switch {
		case buckets[bucket]:
		case in.IsBucket():
			findings = append(findings, Finding{
				Path:     path,
				Message:  fmt.Sprintf("component %s: input bucket %q not available from previous stages", c.Name, bucket),
				Severity: severityError,
			})
		default:
			findings = append(findings, Finding{
				Path:     path,
				Message:  fmt.Sprintf("component %s: input table %q not produced by an earlier stage — assumed to pre-exist in storage; the run fails at read time if it doesn't", c.Name, in.Table),
				Severity: severityWarning,
			})
		}
	}
	return findings
}

// validateSecretRefs enforces the whole-scalar $[name] secret-reference rule
// on every string leaf in a component's decoded config, reusing the shared
// pkg/lib/secrets validator.
func validateSecretRefs(c *datupletv1.ComponentSpec, stageIdx, compIdx int) []Finding {
	base := fmt.Sprintf("stages[%d].components[%d].config", stageIdx, compIdx)

	cfg, err := c.ConfigMap()
	if err != nil {
		return []Finding{{Path: base, Message: err.Error(), Severity: severityError}}
	}
	if cfg == nil {
		return nil
	}

	var findings []Finding
	walkStrings(cfg, base, func(path, s string) {
		if _, err := secrets.Validate(s); err != nil {
			findings = append(findings, Finding{Path: path, Message: err.Error(), Severity: severityError})
		}
	})
	return findings
}

// checkIOCapability enforces the resolved definition's IO declaration (RFC 027
// §4.3) against the pipeline instance's declared inputs/outputs: "none"
// rejects any declaration, "required" rejects an absent one; "optional" (the
// nil-io default) never fires. io is nil-safe via InputsMode/OutputsMode.
func checkIOCapability(c *datupletv1.ComponentSpec, io *datupletv1.ComponentIO, base string) []Finding {
	var findings []Finding

	switch io.InputsMode() {
	case "none":
		if len(c.Inputs) > 0 {
			findings = append(findings, Finding{
				Path:     base + ".inputs",
				Message:  fmt.Sprintf("component %s takes no inputs", c.Name),
				Severity: severityError,
			})
		}
	case "required":
		if len(c.Inputs) == 0 {
			findings = append(findings, Finding{
				Path:     base + ".inputs",
				Message:  fmt.Sprintf("component %s requires at least one input", c.Name),
				Severity: severityError,
			})
		}
	}

	switch io.OutputsMode() {
	case "none":
		if len(c.Outputs) > 0 {
			findings = append(findings, Finding{
				Path:     base + ".outputs",
				Message:  fmt.Sprintf("component %s takes no outputs", c.Name),
				Severity: severityError,
			})
		}
	case "required":
		if len(c.Outputs) == 0 {
			findings = append(findings, Finding{
				Path:     base + ".outputs",
				Message:  fmt.Sprintf("component %s requires at least one output", c.Name),
				Severity: severityError,
			})
		}
	}

	return findings
}

// validateRegistry resolves a component against reg and validates its config
// against the resolved version's JSON Schema. A nil reg skips both (Phase-1
// callers during the R5 cutover; R6/R9 pass a real view). Resolution findings
// come back from reg.Resolve with component-relative paths ("component" /
// "version"), rewritten here under the component's stages[i].components[j] path.
func validateRegistry(c *datupletv1.ComponentSpec, stageIdx, compIdx int, reg RegistryView) []Finding {
	if reg == nil {
		return nil
	}
	base := fmt.Sprintf("stages[%d].components[%d]", stageIdx, compIdx)

	rc, resolveFindings := reg.Resolve(c.Component, c.Version)

	var findings []Finding
	for _, f := range resolveFindings {
		findings = append(findings, Finding{
			Path:     joinKey(base, f.Path),
			Message:  f.Message,
			Severity: f.Severity,
		})
	}

	if rc == nil {
		return findings
	}

	// RFC 027 §4.3: enforce the resolved definition's IO capability against
	// this instance's declared inputs/outputs. Checked whenever the component
	// resolves, independent of any config schema.
	findings = append(findings, checkIOCapability(c, rc.IO, base)...)

	// Phase 3: reject resource requests/limits that exceed the resolved
	// version's registry Max, or name a resource not listed in Max. Checked
	// whenever the component resolves, independent of any config schema
	// (RFC 026 §4.4).
	findings = append(findings, checkResourcesAgainstMax(c.Resources, rc.Resources.Max, base, c.Component)...)

	if rc.ConfigSchema == nil {
		return findings
	}

	cfg, err := c.ConfigMap()
	if err != nil {
		// A malformed config map is already reported by validateSecretRefs.
		return findings
	}
	findings = append(findings, ValidateConfig(rc.ConfigSchema, rc.rawConfigSchema, cfg, base+".config")...)
	return findings
}
