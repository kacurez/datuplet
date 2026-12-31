package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	sdk "github.com/datuplet/datuplet/sdk/go"
	dgarrow "github.com/datuplet/datuplet/sdk/go/arrow"
)

// CursorConfig makes each run ask only for records newer than what the last
// committed run saw.
type CursorConfig struct {
	Field   string `json:"field"`   // dot-path of the record field
	Param   string `json:"param"`   // query parameter the stored value is sent as
	Initial string `json:"initial"` // value sent while nothing is stored; empty sends no parameter
}

// cursorStateKey is the component state key of the cursor.
const cursorStateKey = "cursor"

// storedCursor is the state: the value counts only for the field it was taken
// from.
type storedCursor struct {
	Field string `json:"field"`
	Value string `json:"value"`
}

const (
	maxNumberLen      = 128  // of a number as text
	maxNumberExponent = 1000 // so that an exact value stays small

	// Of the records of one value that a run with a limit keeps in memory.
	maxTieRecords = 10_000
	maxTieBytes   = 16 << 20 // as recordSize estimates

	// maxLookahead is how many pages a limited run requests beyond its limit,
	// while they are empty, to see whether the last value continues.
	maxLookahead = 3
)

var (
	numberRe = regexp.MustCompile(`^-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE]([+-]?[0-9]+))?$`)
	// longFractionRe finds a fraction of a second that time.Time would truncate.
	longFractionRe = regexp.MustCompile(`[.,][0-9]{10}`)
)

// cursorValue is a number or an RFC 3339 timestamp, with the text it is sent as.
// The value can be private data, such as a token when the field is set wrong: it
// must not get into a log, an error or a status message.
type cursorValue struct {
	text   string
	number *big.Rat // nil for a timestamp
	at     time.Time
}

func (v cursorValue) kind() string {
	if v.number != nil {
		return "number"
	}
	return "timestamp"
}

func parseCursorValue(text string) (cursorValue, error) {
	if at, err := time.Parse(time.RFC3339Nano, text); err == nil {
		if longFractionRe.MatchString(text) {
			return cursorValue{}, errors.New("a timestamp has more than 9 digits after the second")
		}
		return cursorValue{text: text, at: at}, nil
	}
	m := numberRe.FindStringSubmatch(text)
	if m == nil {
		return cursorValue{}, errors.New("a value is neither a number nor an RFC 3339 timestamp")
	}
	if len(text) > maxNumberLen {
		return cursorValue{}, fmt.Errorf("a number is longer than %d characters", maxNumberLen)
	}
	if m[1] != "" {
		if exp, err := strconv.Atoi(m[1]); err != nil || exp < -maxNumberExponent || exp > maxNumberExponent {
			return cursorValue{}, fmt.Errorf("the exponent of a number is beyond %d", maxNumberExponent)
		}
	}
	n, ok := new(big.Rat).SetString(text)
	if !ok {
		return cursorValue{}, errors.New("a number cannot be read")
	}
	return cursorValue{text: text, number: n}, nil
}

// compare orders two values of the same kind: numbers by value, timestamps by
// instant.
func (v cursorValue) compare(o cursorValue) (int, error) {
	switch {
	case v.kind() != o.kind():
		return 0, errors.New("the values are a mix of numbers and timestamps, counting the stored or initial one")
	case v.number != nil:
		return v.number.Cmp(o.number), nil
	}
	return v.at.Compare(o.at), nil
}

// cursor follows the largest value of one run. A nil cursor does nothing.
//
// It may only advance to a value if every record up to it that the source
// returned in this run was written. A run that writes all it fetched can take
// the largest. One that is cut by max_records or max_pages needs the records in
// ascending order, counting those it fetched and did not write, and must not end
// between two records of the same value: the next run asks for larger ones only.
// With limited set, write therefore holds the records of the last value back
// until the next value or the end shows that they are complete.
type cursor struct {
	CursorConfig
	sent     *cursorValue // the value of this run's requests, nil for none
	max      *cursorValue // the sent value, then the largest written
	advanced bool
	last     *cursorValue // the previous record's, written or not
	limited  bool         // the run has a limit that can cut it

	unordered bool // a record came after one with a larger value
	cut       bool // the source has records that this run does not write
	split     bool // the first of them has the value of the last one written
	open      bool // it is not known whether the source has more
	held      []map[string]any
	heldBytes int
	heldValue *cursorValue

	secretParam *regexp.Regexp // the parameter in a URL, up to its value
}

// newCursor starts from the stored value, else from initial. state is empty on
// the first run and in a full refresh.
func newCursor(cfg CursorConfig, state map[string]json.RawMessage) (*cursor, error) {
	escaped := url.QueryEscape(cfg.Param)
	c := &cursor{CursorConfig: cfg, secretParam: regexp.MustCompile(`([?&](?:` +
		regexp.QuoteMeta(cfg.Param) + `|` + regexp.QuoteMeta(escaped) + `|` + regexp.QuoteMeta(unescapeBrackets(escaped)) + `)=)[^&#\s"]*`)}
	sent := cfg.Initial
	if raw, ok := state[cursorStateKey]; ok {
		var s storedCursor
		if json.Unmarshal(raw, &s) != nil {
			return nil, errors.New("the stored cursor cannot be read")
		}
		if s.Field == cfg.Field {
			sent = s.Value
		}
	}
	if sent != "" {
		v, err := parseCursorValue(sent)
		if err != nil {
			return nil, fmt.Errorf("the stored or initial cursor: %w", err)
		}
		c.sent, c.max = &v, &v
	}
	return c, nil
}

// String describes the cursor without its value.
func (c *cursor) String() string {
	if c.sent == nil {
		return fmt.Sprintf("Cursor on %s: no value yet, %s is not sent", c.Field, c.Param)
	}
	return fmt.Sprintf("Cursor on %s: %s is sent (a %s of %d characters)", c.Field, c.Param, c.sent.kind(), len(c.sent.text))
}

// requestURL adds the cursor parameter to base.
func (c *cursor) requestURL(base string) (string, error) {
	if c == nil || c.sent == nil {
		return base, nil
	}
	u, err := url.Parse(base)
	if err != nil {
		return "", fmt.Errorf("invalid base URL: %w", err)
	}
	q := u.Query()
	q.Set(c.Param, c.sent.text)
	u.RawQuery = encodeQuery(q)
	return u.String(), nil
}

// redact hides the value of the cursor parameter in the URLs of a text that is
// logged or reported.
func (c *cursor) redact(text string) string {
	if c == nil {
		return text
	}
	return c.secretParam.ReplaceAllString(text, "${1}REDACTED")
}

// hideValue removes the value from the error about a cursor field that does not
// fit the type of its column.
func (c *cursor) hideValue(err error, fields []FieldMapping) error {
	var tv *dgarrow.TypeViolationError
	if c == nil || !errors.As(err, &tv) {
		return err
	}
	within := func(path string) bool { return path == c.Field || strings.HasPrefix(c.Field, path+".") }
	hide := len(fields) == 0 && within(tv.Column)
	for _, f := range fields {
		hide = hide || f.Name == tv.Column && within(f.Path)
	}
	if hide {
		tv.ValuePreview = "the cursor field, not shown"
	}
	return err
}

// next takes the value of a fetched record and returns how it compares to the
// previous one, 1 for the first.
func (c *cursor) next(rec map[string]any) (cursorValue, int, error) {
	fail := func(err error) (cursorValue, int, error) {
		return cursorValue{}, 0, fmt.Errorf("cursor field %q: %w", c.Field, err)
	}
	var text string
	switch v := getValueRaw(rec, c.Field).(type) {
	case json.Number:
		text = v.String()
	case string:
		text = v
	case nil:
		return fail(errors.New("a record has no value, want a number or an RFC 3339 timestamp"))
	case bool:
		return fail(errors.New("a record has a boolean, want a number or an RFC 3339 timestamp"))
	default:
		return fail(errors.New("a record has an object or an array, want a number or an RFC 3339 timestamp"))
	}
	value, err := parseCursorValue(text)
	if err != nil {
		return fail(err)
	}
	if c.max != nil {
		if _, err := value.compare(*c.max); err != nil {
			return fail(err)
		}
	}
	order := 1
	if c.last != nil {
		if order, err = value.compare(*c.last); err != nil {
			return fail(err)
		}
	}
	c.unordered = c.unordered || order < 0
	return value, order, nil
}

// write passes a record on to add, at once or when its value is complete.
func (c *cursor) write(rec map[string]any, add func(map[string]any) error) error {
	if c == nil {
		return add(rec)
	}
	value, order, err := c.next(rec)
	if err != nil {
		return err
	}
	if order != 0 || c.unordered { // unordered, a cut fails anyway
		if err := c.flush(add); err != nil {
			return err
		}
	}
	c.last = &value
	if c.limited {
		size := recordSize(rec)
		if len(c.held) > 0 && (len(c.held) >= maxTieRecords || c.heldBytes+size > maxTieBytes) {
			return fmt.Errorf("cursor: more than %d records or %d MiB share one value of %q, and with max_records or max_pages they are kept in memory until the next value: "+
				"remove the limit or use a field with fewer records per value", maxTieRecords, maxTieBytes>>20, c.Field)
		}
		c.heldBytes += size
	}
	c.held, c.heldValue = append(c.held, rec), &value
	if !c.limited {
		return c.flush(add)
	}
	return nil
}

// recordSize estimates the memory a decoded JSON value takes.
func recordSize(v any) int {
	size := 64
	switch v := v.(type) {
	case string:
		size += len(v)
	case json.Number:
		size += len(v)
	case []any:
		for _, el := range v {
			size += recordSize(el)
		}
	case map[string]any:
		for k, el := range v {
			size += len(k) + recordSize(el)
		}
	}
	return size
}

// flush writes the held records.
func (c *cursor) flush(add func(map[string]any) error) error {
	if len(c.held) == 0 {
		return nil
	}
	for _, rec := range c.held {
		if err := add(rec); err != nil {
			return err
		}
	}
	c.held, c.heldBytes = nil, 0
	if c.max != nil {
		if order, err := c.heldValue.compare(*c.max); err != nil || order <= 0 {
			return err
		}
	}
	c.max, c.advanced = c.heldValue, true
	return nil
}

// pass takes a record that was fetched beyond the limit and is not written.
func (c *cursor) pass(rec map[string]any) error {
	if c == nil || !c.limited {
		return nil
	}
	value, order, err := c.next(rec)
	if err != nil {
		return err
	}
	if !c.cut {
		c.cut, c.split = true, order == 0
	}
	c.last = &value
	return nil
}

// finish writes the held records when the fetch is over, or drops them if the
// limit cut, or may have cut, between records of their value. It returns how many
// it dropped.
func (c *cursor) finish(add func(map[string]any) error) (dropped int, err error) {
	if c == nil {
		return 0, nil
	}
	if c.open && c.last != nil {
		newer := true
		if c.max != nil {
			order, err := c.last.compare(*c.max)
			if err != nil {
				return 0, err
			}
			newer = order > 0
		}
		// Without a newer value the cursor stays, so nothing can be skipped.
		if c.unordered || newer {
			c.cut, c.split = true, true
		}
	}
	if c.cut && c.unordered {
		return 0, fmt.Errorf("cursor: the run stopped at max_records or max_pages, and the records are not in ascending order of %q, so records it did not write would be skipped for good: "+
			"sort the request ascending or remove the limit", c.Field)
	}
	if c.split {
		dropped, c.held, c.heldBytes = len(c.held), nil, 0
	} else {
		if err := c.flush(add); err != nil {
			return 0, err
		}
	}
	if c.cut && !c.advanced && c.open {
		return 0, fmt.Errorf("cursor: only empty pages came after max_records or max_pages, so more records with the same %q may follow, and the cursor could not advance: "+
			"raise the limit, or set page_size or stop_when_empty if an empty page is the end", c.Field)
	}
	if c.cut && !c.advanced {
		return 0, fmt.Errorf("cursor: the run stopped at max_records or max_pages before the cursor could advance, so the next one would fetch the same records: "+
			"more records follow with the same %q as those within the limit, or the API returned none newer than the stored value: raise the limit", c.Field)
	}
	return dropped, nil
}

// save sets the new cursor, which the Commit stores with the rows. Without a
// larger value the stored one stays.
func (c *cursor) save(ctx context.Context, client *sdk.Client) error {
	if c == nil || !c.advanced {
		return nil
	}
	if err := client.SetState(ctx, cursorStateKey, storedCursor{Field: c.Field, Value: c.max.text}); err != nil {
		return &dgarrow.WriteError{Err: err}
	}
	return nil
}
