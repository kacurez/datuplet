package iospec

import (
	"errors"
	"fmt"
	"strings"
)

// Errors of ResolveInput and ResolveOutput, matched with errors.Is.
var (
	ErrNotDeclared   = errors.New("is not declared")
	ErrAmbiguousName = errors.New("is ambiguous")
)

// ResolveInput finds the input entry for a table name a component passes, and
// the table it names. See resolve for the rules.
func ResolveInput(inputs []Input, bucket, name string) (in *Input, b, table string, err error) {
	refs := make([]ref, len(inputs))
	for i := range inputs {
		refs[i] = ref{table: inputs[i].Table, bucket: inputs[i].Bucket, alias: inputs[i].Alias}
	}
	i, b, table, err := resolve("inputs", refs, bucket, name)
	if err != nil {
		return nil, "", "", err
	}
	return &inputs[i], b, table, nil
}

// ResolveOutput is ResolveInput for output entries.
func ResolveOutput(outputs []Output, bucket, name string) (out *Output, b, table string, err error) {
	refs := make([]ref, len(outputs))
	for i := range outputs {
		refs[i] = ref{table: outputs[i].Table, bucket: outputs[i].Bucket, alias: outputs[i].Alias}
	}
	i, b, table, err := resolve("outputs", refs, bucket, name)
	if err != nil {
		return nil, "", "", err
	}
	return &outputs[i], b, table, nil
}

// resolve finds the entry of refs for the name a component passes. With an
// empty bucket, name is an alias, <bucket>.<table> or a bare table name; with
// a bucket, it is a table of that bucket. In this order:
//
//   - an alias names its entry;
//   - a table name, qualified or bare, names the table entry of that table. A
//     bare name that is a table of several buckets is ambiguous. So is a table
//     listed under several aliases, unless one of its entries has no alias:
//     the table name is that entry's name;
//   - a qualified name belongs to the entry of its bucket, a bare one to the
//     only bucket entry.
func resolve(list string, refs []ref, bucket, name string) (entry int, b, table string, err error) {
	shown := name
	if bucket != "" {
		shown = bucket + "." + name
	} else {
		for i, r := range refs {
			if r.alias != "" && r.alias == name {
				b, table = bucketAndTable("", r.table)
				return i, b, table, nil
			}
		}
		if q, t, qualified := strings.Cut(name, "."); qualified {
			bucket, name = q, t
			if bucket == "" {
				name = "" // ".x" names nothing
			}
		}
	}

	var matches, buckets []int
	sameTable := true
	for i, r := range refs {
		if r.bucket != "" {
			if name != "" && (bucket == "" || bucket == r.bucket) {
				buckets = append(buckets, i)
			}
			continue
		}
		if rb, rt := bucketAndTable("", r.table); name != "" && rt == name && (bucket == "" || bucket == rb) {
			sameTable = sameTable && (len(matches) == 0 || refs[matches[0]].table == r.table)
			matches = append(matches, i)
		}
	}
	if len(matches) > 1 && sameTable {
		for _, i := range matches {
			if refs[i].alias == "" {
				matches = []int{i}
				break
			}
		}
	}

	switch {
	case len(matches) == 1:
		b, table = bucketAndTable("", refs[matches[0]].table)
		return matches[0], b, table, nil
	case len(matches) > 1 && sameTable:
		return 0, "", "", fmt.Errorf("table %q %w: %s list it as %s; use an alias", shown, ErrAmbiguousName, list, describe(refs, matches))
	case len(matches) > 1:
		return 0, "", "", fmt.Errorf("table %q %w: %s list %s; use the alias or <bucket>.<table>", shown, ErrAmbiguousName, list, describe(refs, matches))
	case len(buckets) == 1:
		return buckets[0], refs[buckets[0]].bucket, name, nil
	case len(buckets) > 1:
		return 0, "", "", fmt.Errorf("table %q %w: %s list %s; use <bucket>.<table>", shown, ErrAmbiguousName, list, describe(refs, buckets))
	}
	if bucket == "" {
		bucket = "<bucket>"
	}
	if name == "" {
		name = "<table>"
	}
	all := make([]int, len(refs))
	for i := range refs {
		all[i] = i
	}
	return 0, "", "", fmt.Errorf("table %q %w in %s (declared: %s); add `- table: %s.%s` to %s, or use a declared name",
		shown, ErrNotDeclared, list, describe(refs, all), bucket, name, list)
}

// describe lists the entries of refs at the given indexes for a message.
func describe(refs []ref, entries []int) string {
	if len(entries) == 0 {
		return "none"
	}
	parts := make([]string, len(entries))
	for i, e := range entries {
		switch r := refs[e]; {
		case r.bucket != "":
			parts[i] = "bucket " + r.bucket
		case r.alias != "":
			parts[i] = r.table + " (alias " + r.alias + ")"
		default:
			parts[i] = r.table
		}
	}
	return strings.Join(parts, ", ")
}
