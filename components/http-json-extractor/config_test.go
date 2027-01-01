package main

import (
	"strings"
	"testing"
)

func TestParseAndValidate(t *testing.T) {
	tests := []struct {
		name    string
		cfg     Config
		wantErr bool
	}{
		{"ok_no_fields", Config{URL: "https://x"}, false},
		{"ok_fields", Config{URL: "https://x", Fields: []FieldMapping{{Path: "a.b", Name: "ab"}, {Path: "c", Name: "c_1"}}}, false},
		{"ok_schema_inference_empty_defaults_typed", Config{URL: "https://x", SchemaInference: ""}, false},
		{"ok_schema_inference_typed", Config{URL: "https://x", SchemaInference: "typed"}, false},
		{"ok_schema_inference_strings", Config{URL: "https://x", SchemaInference: "strings"}, false},
		{"bad_schema_inference", Config{URL: "https://x", SchemaInference: "bogus"}, true},
		{"empty_url", Config{}, true},
		{"empty_path", Config{URL: "https://x", Fields: []FieldMapping{{Path: "", Name: "n"}}}, true},
		{"bad_name_dot", Config{URL: "https://x", Fields: []FieldMapping{{Path: "a", Name: "a.b"}}}, true},
		{"bad_name_space", Config{URL: "https://x", Fields: []FieldMapping{{Path: "a", Name: "a b"}}}, true},
		{"bad_name_empty", Config{URL: "https://x", Fields: []FieldMapping{{Path: "a", Name: ""}}}, true},
		{"dup_name", Config{URL: "https://x", Fields: []FieldMapping{{Path: "a", Name: "n"}, {Path: "b", Name: "n"}}}, true},
		{"ok_table_name_over_array_path", Config{URL: "https://x", ArrayPath: "User-Records", TableName: "users"}, false},
		{"ok_array_path_as_table", Config{URL: "https://x", ArrayPath: "results"}, false},
		{"bad_table_name", Config{URL: "https://x", TableName: "Users"}, true},
		{"bad_table_name_too_long", Config{URL: "https://x", TableName: strings.Repeat("a", 129)}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ParseAndValidate(&tt.cfg)
			if (err != nil) != tt.wantErr {
				t.Fatalf("ParseAndValidate() err=%v, wantErr=%v", err, tt.wantErr)
			}
		})
	}
}

func TestParseAndValidate_ArrayPathNotATableName(t *testing.T) {
	err := ParseAndValidate(&Config{URL: "https://x", ArrayPath: "User-Records"})
	if err == nil || !strings.Contains(err.Error(), `"User-Records"`) || !strings.Contains(err.Error(), "set table_name") {
		t.Fatalf("err = %v, want it to name the array_path and say to set table_name", err)
	}
}
