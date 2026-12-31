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
	ErrInvalidName   = errors.New("is invalid")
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

// resolve finds the entry of refs for the name a component passes. With a
// bucket, or as <bucket>.<table>, the name is qualified: it names the table
// entry of that table, else a table of that bucket's entry. A table listed
// under several aliases is ambiguous, unless one of its entries has no alias.
//
// A bare name resolves in this order:
//
//   - an alias names its entry;
//   - a table name names the only table entry of that name without an alias. An
//     entry with an alias never matches by its bare table name: a component
//     that writes orders to a bucket entry must not reach mart.orders, which
//     goes by another name. Several such entries are ambiguous;
//   - any other name is a table of the only bucket entry.
//
// The table name must be a valid one, however it is passed: a bucket entry
// takes any table, so nothing else checks it.
func resolve(list string, refs []ref, bucket, name string) (entry int, b, table string, err error) {
	shown := name
	qualified := bucket != ""
	if qualified {
		shown = bucket + "." + name
	} else {
		for i, r := range refs {
			if r.alias != "" && r.alias == name {
				b, table = bucketAndTable("", r.table)
				return i, b, table, nil
			}
		}
		if q, t, ok := strings.Cut(name, "."); ok {
			bucket, name, qualified = q, t, true
		}
	}
	if !tableNameRegex.MatchString(name) {
		return 0, "", "", fmt.Errorf("table name %q %w: use lowercase letters, digits and underscores, not starting with a digit, 1-128 characters", name, ErrInvalidName)
	}

	var matches, buckets []int
	for i, r := range refs {
		if r.bucket != "" {
			if !qualified || bucket == r.bucket {
				buckets = append(buckets, i)
			}
			continue
		}
		rb, rt := bucketAndTable("", r.table)
		if rt == name && (qualified && rb == bucket || !qualified && r.alias == "") {
			matches = append(matches, i)
		}
	}
	if qualified && len(matches) > 1 {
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
	case len(matches) > 1 && qualified:
		return 0, "", "", fmt.Errorf("table %q %w: %s list it as %s; use an alias", shown, ErrAmbiguousName, list, describe(refs, matches))
	case len(matches) > 1:
		return 0, "", "", fmt.Errorf("table %q %w: %s list %s; use <bucket>.<table>", shown, ErrAmbiguousName, list, describe(refs, matches))
	case len(buckets) == 1:
		return buckets[0], refs[buckets[0]].bucket, name, nil
	case len(buckets) > 1:
		return 0, "", "", fmt.Errorf("table %q %w: %s list %s; use <bucket>.<table>", shown, ErrAmbiguousName, list, describe(refs, buckets))
	}
	if bucket == "" {
		bucket = "<bucket>"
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
