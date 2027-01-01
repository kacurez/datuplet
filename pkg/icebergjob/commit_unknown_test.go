package icebergjob

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	icebergtable "github.com/apache/iceberg-go/table"
)

// unknownCatalog answers the first unknown commits with a 5xx: the ones listed
// in lands were made all the same.
type unknownCatalog struct {
	catalog.Catalog
	unknown int
	lands   map[int]bool
	commits int
	before  func(commit int) // runs before a commit reaches the catalog
	late    func() error     // makes the last commit that did not land
	loadErr error            // of every load after the first 5xx
}

func (c *unknownCatalog) LoadTable(ctx context.Context, ident icebergtable.Identifier) (*icebergtable.Table, error) {
	if c.loadErr != nil && c.commits > 0 {
		return nil, c.loadErr
	}
	t, err := c.Catalog.LoadTable(ctx, ident)
	if err != nil {
		return nil, err
	}
	return icebergtable.New(t.Identifier(), t.Metadata(), t.MetadataLocation(), t.FS, c), nil
}

func (c *unknownCatalog) CommitTable(ctx context.Context, ident icebergtable.Identifier, reqs []icebergtable.Requirement, updates []icebergtable.Update) (icebergtable.Metadata, string, error) {
	c.commits++
	n := c.commits
	if c.before != nil {
		c.before(n)
	}
	if n > c.unknown {
		md, loc, err := c.Catalog.CommitTable(ctx, ident, reqs, updates)
		if err != nil { // a failed requirement, a 409 of the REST catalog
			err = fmt.Errorf("%w: %w", rest.ErrCommitFailed, err)
		}
		return md, loc, err
	}
	send := func() error {
		_, _, err := c.Catalog.CommitTable(context.WithoutCancel(ctx), ident, reqs, updates)
		return err
	}
	if c.lands[n] {
		if err := send(); err != nil {
			return nil, "", err
		}
	} else {
		c.late = send
	}
	return nil, "", fmt.Errorf("504 Gateway Timeout: %w", rest.ErrCommitStateUnknown)
}

// A commit the catalog answered with a 5xx is looked up by its key: it is not
// made twice when it landed, at once or late, and made again when it did not.
func TestCommitTableFilesResolvesUnknownOutcome(t *testing.T) {
	ident := icebergtable.Identifier{"ns1", "unknown"}
	for _, tc := range []struct {
		name    string
		cat     unknownCatalog
		late    bool
		commits int
		files   int
		hit     bool
		unknown bool
	}{
		{name: "landed", cat: unknownCatalog{unknown: 1, lands: map[int]bool{1: true}}, commits: 1, files: 1, hit: true},
		{name: "did not land", cat: unknownCatalog{unknown: 1}, commits: 2, files: 1},
		{name: "landed while committed again", cat: unknownCatalog{unknown: 1}, late: true, commits: 2, files: 1, hit: true},
		{name: "never answered, last one landed", cat: unknownCatalog{unknown: 99, lands: map[int]bool{5: true}}, commits: 5, files: 1, hit: true},
		{name: "never lands", cat: unknownCatalog{unknown: 99}, commits: 5, unknown: true},
		{name: "catalog gone", cat: unknownCatalog{unknown: 1, loadErr: errors.New("connection refused")}, commits: 1, unknown: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fx := newCommitSharedFixture(t, ident)
			// Lets iceberg-go replay a commit after a conflict by itself.
			setTableProps(t, fx.cat, ident, iceberg.Properties{icebergtable.CommitNumRetriesKey: "3"})
			if _, err := CommitTableFiles(context.Background(), fx.cat, ident, []string{fx.writeParquet("data/seed.parquet", 0)}, nil, WriteModeAppend, nil, "seed"); err != nil {
				t.Fatal(err)
			}
			cat := tc.cat
			cat.Catalog = fx.cat
			if tc.late {
				cat.before = func(n int) {
					if n == 2 {
						if err := cat.late(); err != nil {
							t.Error(err)
						}
					}
				}
			}
			res, err := CommitTableFiles(context.Background(), &cat, ident,
				[]string{fx.writeParquet("data/a.parquet", 1)}, nil, WriteModeAppend, nil, "k")
			if tc.unknown {
				if !errors.Is(err, rest.ErrCommitStateUnknown) {
					t.Errorf("err = %v, want ErrCommitStateUnknown", err)
				}
			} else if err != nil || res.SnapshotIDAfter == "" || res.IdempotencyHit != tc.hit {
				t.Fatalf("result = %+v, %v; want a snapshot, hit=%v", res, err, tc.hit)
			}
			if cat.commits != tc.commits {
				t.Errorf("%d commits sent, want %d", cat.commits, tc.commits)
			}
			tbl := mustLoad(t, fx.cat, ident)
			if files, _ := liveCounts(t, tbl); files != 1+tc.files {
				t.Errorf("%d data files, want the seed and %d", files, tc.files)
			}
		})
	}
}

// Without a key an unknown outcome cannot be looked up, so nothing is retried.
func TestCommitTableFilesUnknownWithoutKey(t *testing.T) {
	ident := icebergtable.Identifier{"ns1", "unknown"}
	fx := newCommitSharedFixture(t, ident)
	cat := &unknownCatalog{Catalog: fx.cat, unknown: 1}
	_, err := CommitTableFiles(context.Background(), cat, ident, []string{fx.writeParquet("data/a.parquet", 1)}, nil, WriteModeAppend, nil, "")
	if !errors.Is(err, rest.ErrCommitStateUnknown) || cat.commits != 1 {
		t.Errorf("err = %v after %d commits", err, cat.commits)
	}
}
