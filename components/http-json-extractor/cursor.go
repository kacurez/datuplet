package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"net/url"
	"regexp"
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

var numberRe = regexp.MustCompile(`^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?$`)

// cursorValue is a number or an RFC 3339 timestamp, with the text it is sent as.
type cursorValue struct {
	text   string
	number *big.Float // nil for a timestamp
	at     time.Time
}

func parseCursorValue(text string) (cursorValue, error) {
	if at, err := time.Parse(time.RFC3339Nano, text); err == nil {
		return cursorValue{text: text, at: at}, nil
	}
	if numberRe.MatchString(text) {
		if n, _, err := big.ParseFloat(text, 10, 256, big.ToNearestEven); err == nil && !n.IsInf() {
			return cursorValue{text: text, number: n}, nil
		}
	}
	return cursorValue{}, fmt.Errorf("%q is neither a number nor an RFC 3339 timestamp", text)
}

// compare orders two values of the same kind: numbers by value, timestamps by
// instant.
func (v cursorValue) compare(o cursorValue) (int, error) {
	switch {
	case (v.number == nil) != (o.number == nil):
		return 0, fmt.Errorf("cannot compare %q with %q: one is a number, the other a timestamp", v.text, o.text)
	case v.number != nil:
		return v.number.Cmp(o.number), nil
	}
	return v.at.Compare(o.at), nil
}

// cursor follows the largest value of one run. A nil cursor does nothing.
type cursor struct {
	CursorConfig
	sent     string       // the value of this run's requests
	max      *cursorValue // the stored or initial value, then the largest seen
	last     *cursorValue // the previous record's
	advanced bool
	// ascending says that the records came in ascending order, which a run that
	// stops at a limit needs: else it passes over records it did not fetch.
	ascending bool
}

// newCursor starts from the stored value, else from initial. state is empty on
// the first run and in a full refresh.
func newCursor(cfg CursorConfig, state map[string]json.RawMessage) (*cursor, error) {
	c := &cursor{CursorConfig: cfg, sent: cfg.Initial, ascending: true}
	if raw, ok := state[cursorStateKey]; ok {
		var s storedCursor
		if err := json.Unmarshal(raw, &s); err != nil {
			return nil, fmt.Errorf("stored cursor: %w", err)
		}
		if s.Field == cfg.Field {
			c.sent = s.Value
		}
	}
	if c.sent != "" {
		v, err := parseCursorValue(c.sent)
		if err != nil {
			return nil, fmt.Errorf("cursor: %w", err)
		}
		c.max = &v
	}
	return c, nil
}

// requestURL adds the cursor parameter to base.
func (c *cursor) requestURL(base string) (string, error) {
	if c == nil || c.sent == "" {
		return base, nil
	}
	u, err := url.Parse(base)
	if err != nil {
		return "", fmt.Errorf("invalid base URL: %w", err)
	}
	q := u.Query()
	q.Set(c.Param, c.sent)
	u.RawQuery = encodeQuery(q)
	return u.String(), nil
}

// observe takes one record that is written.
func (c *cursor) observe(rec map[string]any) error {
	if c == nil {
		return nil
	}
	var text string
	switch v := getValueRaw(rec, c.Field).(type) {
	case json.Number:
		text = v.String()
	case string:
		text = v
	default:
		return fmt.Errorf("cursor field %q: a record has %v, want a number or an RFC 3339 timestamp", c.Field, v)
	}
	value, err := parseCursorValue(text)
	if err != nil {
		return fmt.Errorf("cursor field %q: %w", c.Field, err)
	}
	if c.last != nil {
		order, err := value.compare(*c.last)
		if err != nil {
			return fmt.Errorf("cursor field %q: %w", c.Field, err)
		}
		c.ascending = c.ascending && order >= 0
	}
	c.last = &value
	if c.max != nil {
		order, err := value.compare(*c.max)
		if err != nil {
			return fmt.Errorf("cursor field %q: %w", c.Field, err)
		}
		if order <= 0 {
			return nil
		}
	}
	c.max, c.advanced = &value, true
	return nil
}

// checkLimited fails a run that stopped at a limit and whose records were not
// in ascending order.
func (c *cursor) checkLimited() error {
	if c == nil || c.ascending {
		return nil
	}
	return fmt.Errorf("cursor: the run stopped at max_records or max_pages, and the records are not in ascending order of %q, so records it did not fetch would be skipped for good: "+
		"sort the request ascending or remove the limit", c.Field)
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
