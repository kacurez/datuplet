package lakekeeper

import (
	"encoding/json"
	"testing"
)

func TestWarehouseUnmarshalJSON(t *testing.T) {
	for in, want := range map[string]Warehouse{
		`{"name":"wh","id":"a","warehouse-id":"b"}`: {Name: "wh", ID: "b"},
		`{"name":"wh","id":"a"}`:                    {Name: "wh", ID: "a"},
	} {
		var got Warehouse
		if err := json.Unmarshal([]byte(in), &got); err != nil {
			t.Fatalf("%s: %v", in, err)
		}
		if got != want {
			t.Errorf("%s: got %+v, want %+v", in, got, want)
		}
	}
}
