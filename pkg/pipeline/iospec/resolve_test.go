package iospec

import (
	"errors"
	"strings"
	"testing"
)

func TestResolve(t *testing.T) {
	table := func(tbl, alias string) ref { return ref{table: tbl, alias: alias} }
	bucket := func(b string) ref { return ref{bucket: b} }
	for _, tc := range []struct {
		name         string
		refs         []ref
		bucket, pass string
		entry        int
		want         string // <bucket>.<table>
		err          error
		msg          []string
	}{
		{name: "alias", refs: []ref{table("raw.a", ""), table("raw.orders", "o")}, pass: "o", entry: 1, want: "raw.orders"},
		{name: "alias beats a bucket entry", refs: []ref{bucket("tmp"), table("raw.orders", "o")}, pass: "o", entry: 1, want: "raw.orders"},
		{name: "alias is no table of a bucket", refs: []ref{table("raw.orders", "o")}, bucket: "raw", pass: "o", err: ErrNotDeclared, msg: []string{`"raw.o"`}},
		{name: "qualified in one string", refs: []ref{table("mart.a", ""), table("raw.a", "")}, pass: "raw.a", entry: 1, want: "raw.a"},
		{name: "qualified in two fields", refs: []ref{table("mart.a", ""), table("raw.a", "")}, bucket: "raw", pass: "a", entry: 1, want: "raw.a"},
		{name: "qualified aliased table", refs: []ref{table("raw.a", "x")}, bucket: "raw", pass: "a", want: "raw.a"},
		{name: "qualified table entry beats its bucket entry", refs: []ref{bucket("raw"), table("raw.a", "")}, bucket: "raw", pass: "a", entry: 1, want: "raw.a"},
		{name: "qualified in a bucket entry", refs: []ref{bucket("tmp"), bucket("raw")}, bucket: "raw", pass: "a", entry: 1, want: "raw.a"},
		{name: "qualified in a bucket entry, one string", refs: []ref{bucket("tmp"), bucket("raw")}, pass: "raw.a", entry: 1, want: "raw.a"},
		{name: "qualified, other bucket", refs: []ref{bucket("raw"), table("mart.a", "m")}, bucket: "ref", pass: "a", err: ErrNotDeclared,
			msg: []string{`"ref.a"`, "bucket raw, mart.a (alias m)", "- table: ref.a"}},
		{name: "qualified, other table", refs: []ref{table("raw.a", "")}, bucket: "raw", pass: "b", err: ErrNotDeclared, msg: []string{"- table: raw.b"}},
		{name: "bare table name", refs: []ref{bucket("tmp"), table("raw.a", "")}, pass: "a", entry: 1, want: "raw.a"},
		{name: "bare name of an aliased table", refs: []ref{table("raw.a", "x")}, pass: "a", err: ErrNotDeclared, msg: []string{"raw.a (alias x)"}},
		{name: "bare name of an aliased table goes to the only bucket", refs: []ref{table("mart.orders", "published"), bucket("raw")}, pass: "orders", entry: 1, want: "raw.orders"},
		{name: "bare name of an aliased table with two buckets", refs: []ref{table("mart.a", "m"), bucket("raw"), bucket("tmp")}, pass: "a", err: ErrAmbiguousName,
			msg: []string{"bucket raw, bucket tmp"}},
		{name: "bare name of an aliased and an unaliased table", refs: []ref{table("mart.a", "m"), table("raw.a", "")}, pass: "a", entry: 1, want: "raw.a"},
		{name: "bare name in two buckets", refs: []ref{table("raw.a", ""), table("mart.a", "")}, pass: "a", err: ErrAmbiguousName,
			msg: []string{"raw.a, mart.a", "use <bucket>.<table>"}},
		{name: "bare name in two buckets does not fall through to a bucket entry", refs: []ref{table("raw.a", ""), table("mart.a", ""), bucket("tmp")}, pass: "a", err: ErrAmbiguousName,
			msg: []string{"raw.a, mart.a"}},
		{name: "bare name to the only bucket", refs: []ref{table("mart.b", ""), bucket("raw")}, pass: "a", entry: 1, want: "raw.a"},
		{name: "bare name with two buckets", refs: []ref{bucket("raw"), bucket("tmp")}, pass: "a", err: ErrAmbiguousName, msg: []string{"bucket raw, bucket tmp"}},
		{name: "bare name with no bucket", refs: []ref{table("raw.a", "")}, pass: "b", err: ErrNotDeclared, msg: []string{"declared: raw.a", "- table: <bucket>.b"}},
		{name: "one table under two aliases, qualified", refs: []ref{table("raw.a", "x"), table("raw.a", "y")}, bucket: "raw", pass: "a", err: ErrAmbiguousName,
			msg: []string{"alias x", "alias y", "use an alias"}},
		{name: "one table under two aliases, bare", refs: []ref{table("raw.a", "x"), table("raw.a", "y")}, pass: "a", err: ErrNotDeclared, msg: []string{"alias x", "alias y"}},
		{name: "one table under two aliases, by alias", refs: []ref{table("raw.a", "x"), table("raw.a", "y")}, pass: "y", entry: 1, want: "raw.a"},
		{name: "one table with and without alias, qualified", refs: []ref{table("raw.a", "x"), table("raw.a", "")}, bucket: "raw", pass: "a", entry: 1, want: "raw.a"},
		{name: "one table with and without alias, bare", refs: []ref{table("raw.a", "x"), table("raw.a", "")}, pass: "a", entry: 1, want: "raw.a"},
		{name: "nothing declared", bucket: "raw", pass: "a", err: ErrNotDeclared, msg: []string{"declared: none"}},
		{name: "table without a bucket", refs: []ref{bucket("raw"), table("raw.a", "")}, pass: ".a", err: ErrNotDeclared},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entry, b, tbl, err := resolve("inputs", tc.refs, tc.bucket, tc.pass)
			if !errors.Is(err, tc.err) {
				t.Fatalf("err = %v, want %v", err, tc.err)
			}
			if err != nil {
				for _, m := range append(tc.msg, "inputs") {
					if !strings.Contains(err.Error(), m) {
						t.Errorf("message %q lacks %q", err, m)
					}
				}
				return
			}
			if got := b + "." + tbl; entry != tc.entry || got != tc.want {
				t.Errorf("entry %d %s, want %d %s", entry, got, tc.entry, tc.want)
			}
		})
	}
}

// A bucket entry takes any table, but only under a valid table name.
func TestResolveTableNameContract(t *testing.T) {
	long := strings.Repeat("a", 128)
	for _, tc := range []struct {
		bucket, pass string
		ok           bool
	}{
		{"raw", "a", true},
		{"raw", "_a1", true},
		{"raw", long, true},
		{"", long, true},
		{"", "raw." + long, true},
		{"raw", long + "a", false},
		{"", long + "a", false},
		{"", "raw." + long + "a", false},
		{"raw", "a.b", false},
		{"", "raw.a.b", false},
		{"raw", "Orders", false},
		{"", "Orders", false},
		{"", "raw.Orders", false},
		{"raw", "a/b", false},
		{"", "a/b", false},
		{"raw", "..", false},
		{"", "..", false},
		{"raw", "../a", false},
		{"raw", "a-b", false},
		{"raw", "1a", false},
		{"raw", "a\n", false},
		{"raw", "", false},
		{"", "", false},
		{"", "raw.", false},
	} {
		_, _, in, inErr := ResolveInput([]Input{{Bucket: "raw"}}, tc.bucket, tc.pass)
		_, _, out, outErr := ResolveOutput([]Output{{Bucket: "raw"}}, tc.bucket, tc.pass)
		for list, got := range map[string]struct {
			table string
			err   error
		}{"input": {in, inErr}, "output": {out, outErr}} {
			if tc.ok {
				if got.err != nil || got.table != strings.TrimPrefix(tc.pass, "raw.") {
					t.Errorf("%s (%q, %q) = %q, %v", list, tc.bucket, tc.pass, got.table, got.err)
				}
				continue
			}
			if !errors.Is(got.err, ErrInvalidName) || !strings.Contains(got.err.Error(), "lowercase letters, digits and underscores") {
				t.Errorf("%s (%q, %q): err = %v, want ErrInvalidName", list, tc.bucket, tc.pass, got.err)
			}
		}
	}
}

func TestResolveInputAndOutput(t *testing.T) {
	inputs := []Input{{Bucket: "raw"}, {Table: "ref.a", Alias: "x"}}
	if in, b, tbl, err := ResolveInput(inputs, "", "x"); err != nil || in != &inputs[1] || b != "ref" || tbl != "a" {
		t.Errorf("ResolveInput = %v %s.%s %v", in, b, tbl, err)
	}
	if _, _, _, err := ResolveInput(inputs, "mart", "a"); !errors.Is(err, ErrNotDeclared) || !strings.Contains(err.Error(), "to inputs") {
		t.Errorf("ResolveInput(mart.a) = %v", err)
	}
	outputs := []Output{{Table: "ref.a", Alias: "x"}, {Bucket: "raw"}}
	if out, b, tbl, err := ResolveOutput(outputs, "", "new"); err != nil || out != &outputs[1] || b != "raw" || tbl != "new" {
		t.Errorf("ResolveOutput = %v %s.%s %v", out, b, tbl, err)
	}
	if _, _, _, err := ResolveOutput(outputs, "mart", "a"); !errors.Is(err, ErrNotDeclared) || !strings.Contains(err.Error(), "to outputs") {
		t.Errorf("ResolveOutput(mart.a) = %v", err)
	}
}
