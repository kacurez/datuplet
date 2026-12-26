package framework

import (
	"fmt"
	"strings"
	"testing"
)

func TestFGAHarnessFormatRedactsAPIKey(t *testing.T) {
	const key = "fga-api-key-value"
	h := &FGAHarness{OpenFGAStoreID: "store", openFGAToken: key}
	for _, verb := range []string{"%v", "%+v", "%s"} {
		for _, v := range []any{h, *h} {
			if got := fmt.Sprintf(verb, v); strings.Contains(got, key) {
				t.Errorf("%s of %T leaks the API key: %s", verb, v, got)
			}
		}
	}
}
