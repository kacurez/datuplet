package iospec

import (
	"fmt"
	"regexp"
	"strconv"
	"time"
)

// lastRegex caps the number at five digits, which keeps every cutoff within
// the range of a time.Duration.
var lastRegex = regexp.MustCompile(`^([1-9][0-9]{0,4})([dh])$`)

// Cutoff returns the start of the window that r.Last describes for a run
// triggered at runTime: runTime rounded down to the start of its UTC day (unit
// d) or UTC hour (unit h), minus Last.
func (r *Read) Cutoff(runTime time.Time) (time.Time, error) {
	m := lastRegex.FindStringSubmatch(r.Last)
	if m == nil {
		return time.Time{}, fmt.Errorf("invalid read.last %q: %s", r.Last, lastHint)
	}
	n, err := strconv.Atoi(m[1])
	if err != nil {
		return time.Time{}, err
	}
	unit := time.Hour
	if m[2] == "d" {
		unit = 24 * time.Hour
	}
	return runTime.UTC().Truncate(unit).Add(-time.Duration(n) * unit), nil
}

const lastHint = "must be a whole number of days or hours from 1 to 99999, such as 7d or 36h"

// validateWindow checks the fields of a table entry's read that belong to
// mode window.
func validateWindow(path string, r *Read, mode string) []Finding {
	if mode != ReadModeWindow {
		var findings []Finding
		if r != nil && r.Column != "" {
			findings = append(findings, errorf(path+".column", "read.column belongs to read.mode window"))
		}
		if r != nil && r.Last != "" {
			findings = append(findings, errorf(path+".last", "read.last belongs to read.mode window"))
		}
		return findings
	}
	var findings []Finding
	switch {
	case r.Column == "":
		findings = append(findings, errorf(path+".column", "read.column is required with read.mode window"))
	case !topLevelColumnRegex.MatchString(r.Column):
		findings = append(findings, errorf(path+".column", "read.column %q must be a top-level column, without dots", r.Column))
	}
	switch {
	case r.Last == "":
		findings = append(findings, errorf(path+".last", "read.last is required with read.mode window"))
	case !lastRegex.MatchString(r.Last):
		findings = append(findings, errorf(path+".last", "invalid read.last %q: %s", r.Last, lastHint))
	}
	return findings
}

// validateOnRewrite checks read.onRewrite, which belongs to mode new.
func validateOnRewrite(path string, r *Read, mode string) []Finding {
	switch {
	case r == nil || r.OnRewrite == "":
		return nil
	case mode != ReadModeNew:
		return []Finding{errorf(path+".onRewrite", "read.onRewrite belongs to read.mode new")}
	case r.OnRewrite != OnRewriteFail && r.OnRewrite != OnRewriteRebuild:
		return []Finding{errorf(path+".onRewrite", "invalid read.onRewrite %q (supported: %s, %s)", r.OnRewrite, OnRewriteFail, OnRewriteRebuild)}
	}
	return nil
}

// topLevelColumnRegex applies to read.column and clusterBy, which the gateway
// looks up among the top-level columns only.
var topLevelColumnRegex = regexp.MustCompile(`^[^.]+$`)
