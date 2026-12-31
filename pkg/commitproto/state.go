package commitproto

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
)

// Limits of the keys of a component's state, within MaxStateBytes of all of it.
const (
	MaxStateKeys     = 1000
	MaxStateKeyBytes = 256
)

// WithStateKey returns a copy of state with key set to value, which it keeps
// compact and not sharing memory with the argument. It refuses a pair larger
// than a whole state before it looks at it. No error holds the value.
func WithStateKey(state map[string]json.RawMessage, key string, value []byte) (map[string]json.RawMessage, error) {
	if n := len(key) + len(value); n > MaxStateBytes {
		return nil, fmt.Errorf("state: a key and value of %d bytes, the limit is %d", n, MaxStateBytes)
	}
	if key == "" {
		return nil, errors.New("state: a key is required")
	}
	if err := checkText("state: key", key, MaxStateKeyBytes); err != nil {
		return nil, err
	}
	if _, ok := state[key]; !ok && len(state) >= MaxStateKeys {
		return nil, fmt.Errorf("state: more than %d keys", MaxStateKeys)
	}
	var compact bytes.Buffer
	if json.Compact(&compact, value) != nil {
		return nil, fmt.Errorf("state %q: the value is not JSON", key)
	}
	next := maps.Clone(state)
	if next == nil {
		next = map[string]json.RawMessage{}
	}
	next[key] = bytes.Clone(compact.Bytes())
	raw, err := json.Marshal(next)
	if err != nil {
		return nil, fmt.Errorf("state %q: the value is not JSON", key)
	}
	if err := (&Intent{State: raw}).Validate(); err != nil {
		return nil, err
	}
	return next, nil
}
