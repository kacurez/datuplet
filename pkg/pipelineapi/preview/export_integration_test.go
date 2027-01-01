//go:build integration

package preview

import (
	"context"
	"testing"
)

// StartLakekeeperWarehouse starts the real Lakekeeper of this package's tests
// with the warehouse "wh", for tests of packages that import this one. token is
// the project admin's.
func StartLakekeeperWarehouse(t *testing.T) (catalogURL, projectID string, token func(context.Context) (string, error)) {
	t.Helper()
	e := startLakekeeper(t)
	e.createWarehouse(t, "wh")
	return e.base + "/catalog", e.projectID, func(context.Context) (string, error) { return e.token("admin") }
}
