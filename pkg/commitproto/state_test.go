package commitproto

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

func TestWithStateKey(t *testing.T) {
	pad := strings.Repeat(" ", MaxStateBytes-100)
	old := map[string]json.RawMessage{"a": json.RawMessage(`1`)}
	got, err := WithStateKey(old, "b", []byte(pad+"[1, 2]"))
	if err != nil || string(got["b"]) != `[1,2]` || cap(got["b"]) > 64 || len(old) != 1 {
		t.Errorf("state = %s, %v; the argument %s", got, err, old)
	}

	full := map[string]json.RawMessage{}
	for i := range MaxStateKeys {
		full[fmt.Sprint(i)] = json.RawMessage(`1`)
	}
	if _, err := WithStateKey(full, "0", []byte(`2`)); err != nil {
		t.Errorf("change of a key of a full state: %v", err)
	}
	half := `"` + strings.Repeat("x", MaxStateBytes/2) + `"`
	for name, tc := range map[string]struct {
		state             map[string]json.RawMessage
		key, value, wants string
	}{
		"whitespace":  {old, "b", strings.Repeat(" ", MaxStateBytes) + "1", "the limit is 65536"},
		"long pair":   {old, strings.Repeat("k", MaxStateBytes), "1", "the limit is 65536"},
		"long key":    {old, strings.Repeat("k", MaxStateKeyBytes+1), "1", "the limit is 256"},
		"many keys":   {full, "new", "1", "more than 1000 keys"},
		"whole state": {map[string]json.RawMessage{"a": json.RawMessage(half)}, "b", half, "the limit is 65536"},
		"no key":      {old, "", "1", "key is required"},
		"not JSON":    {old, "b", "{secret", "not JSON"},
	} {
		_, err := WithStateKey(tc.state, tc.key, []byte(tc.value))
		if err == nil || !strings.Contains(err.Error(), tc.wants) || strings.Contains(err.Error(), "secret") || len(err.Error()) > 600 {
			t.Errorf("%s: %.700v", name, err)
		}
	}
}
