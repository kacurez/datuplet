package k8s

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/client"

	datupletv1 "github.com/datuplet/datuplet/pkg/k8s/api/v1"
	"github.com/datuplet/datuplet/pkg/pipelineapi/authz"
	"github.com/datuplet/datuplet/pkg/pipelineapi/metrics"
	"github.com/datuplet/datuplet/pkg/pipelineapi/store"
)

// orphanRunTuplesAge is the breadcrumb-staleness threshold for the
// orphan sweep: a run_tuples row whose created_at is older than this
// AND has no live runs row in non-terminal state AND no live PipelineRun
// is treated as a crashed-trigger leftover and purged. 30 minutes is the
// 30 minutes: long enough that a slow trigger (FGA write + K8s create +
// DB insert) won't be misclassified as a crash, short enough that the
// crash-recovery cancel SLO of ≤5min still gets hit on the next sweep.
const orphanRunTuplesAge = 30 * time.Minute

// terminalDBPhases mirrors runbackend.terminalPhases but lives here so
// the reaper doesn't import runbackend (would cycle: runbackend already
// imports pkg8s for K8s helpers). The set must stay in sync.
var terminalDBPhases = map[string]bool{
	"Succeeded":         true,
	"FailedUser":        true,
	"FailedApplication": true,
	"Cancelled":         true,
	"Expired":           true,
}

// runTupleSweepRow is the join row returned by the reaper's scan over
// run_tuples LEFT JOIN runs.
type runTupleSweepRow struct {
	RunID     uuid.UUID
	Tuples    []authz.Tuple
	HasRun    bool
	RunPhase  string
	CreatedAt time.Time
	SweptAt   *time.Time
}

// ReapRunTuples revokes the FGA tuples of finished runs in two phases. A row
// qualifies when its run is terminal, or when it is an orphan: no runs row,
// older than orphanRunTuplesAge and no live PipelineRun. Then:
//
//  1. never swept → sweep the run identity and mark the row swept (cancel
//     may have done this already);
//  2. swept at least authz.FinalSweepGrace ago and no pod of the run left →
//     sweep again and drop the row.
//
// A sweep that fails or does not come back clean leaves the row as it is for
// the next tick. A nil authzr (OpenFGA unavailable) keeps every row.
func ReapRunTuples(ctx context.Context, pool *pgxpool.Pool, k8sClient client.Client, authzr authz.Authorizer) error {
	if pool == nil || k8sClient == nil {
		return fmt.Errorf("ReapRunTuples: pool and k8sClient are required")
	}
	if authzr == nil {
		log.Printf("pipeline-api reaper: OpenFGA unavailable, keeping run_tuples rows for the next sweep")
		return nil
	}

	rows, err := pool.Query(ctx, `
		SELECT rt.run_id, rt.tuples, rt.created_at, rt.swept_at,
		       (r.id IS NOT NULL) AS has_run,
		       COALESCE(r.phase, '') AS run_phase
		  FROM run_tuples rt
		  LEFT JOIN runs r ON r.id = rt.run_id`)
	if err != nil {
		return fmt.Errorf("ReapRunTuples: select: %w", err)
	}
	defer rows.Close()

	cutoff := time.Now().Add(-orphanRunTuplesAge)

	var sweepRows []runTupleSweepRow
	for rows.Next() {
		var (
			id        uuid.UUID
			raw       []byte
			createdAt time.Time
			sweptAt   *time.Time
			hasRun    bool
			runPhase  string
		)
		if err := rows.Scan(&id, &raw, &createdAt, &sweptAt, &hasRun, &runPhase); err != nil {
			return fmt.Errorf("ReapRunTuples: scan: %w", err)
		}
		tuples, err := decodeRunTuples(raw)
		if err != nil {
			log.Printf("pipeline-api reaper: skip run=%s — decode tuples: %v", id, err)
			continue
		}
		sweepRows = append(sweepRows, runTupleSweepRow{
			RunID: id, Tuples: tuples,
			HasRun: hasRun, RunPhase: runPhase, CreatedAt: createdAt, SweptAt: sweptAt,
		})
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("ReapRunTuples: iterate: %w", err)
	}

	// All Kubernetes probes share one budget: rows that need none are swept
	// even when the API stalls.
	probeCtx, cancel := halfBudget(ctx)
	defer cancel()
	for _, r := range sweepRows {
		switch {
		case r.HasRun && terminalDBPhases[r.RunPhase]:
		case !r.HasRun && r.CreatedAt.Before(cutoff):
			live, perr := pipelineRunIsLive(probeCtx, k8sClient, r.RunID)
			if perr != nil {
				log.Printf("pipeline-api reaper: probe PipelineRun run=%s: %v (skip — retry next sweep)", r.RunID, perr)
				continue
			}
			if live {
				continue
			}
		default:
			continue
		}
		if err := sweepRunTuplesRow(ctx, probeCtx, pool, k8sClient, authzr, r); err != nil {
			log.Printf("pipeline-api reaper: tuples of run=%s: %v (retry next sweep)", r.RunID, err)
		}
	}
	return nil
}

// sweepRunTuplesRow performs the phase of ReapRunTuples that r is due for.
// probeCtx bounds its Kubernetes calls.
func sweepRunTuplesRow(ctx, probeCtx context.Context, pool *pgxpool.Pool, k8sClient client.Client, authzr authz.Authorizer, r runTupleSweepRow) error {
	final := r.SweptAt != nil
	if final {
		if time.Since(*r.SweptAt) < authz.FinalSweepGrace {
			return nil
		}
		gone, err := runPodsGone(probeCtx, k8sClient, r.RunID)
		if err != nil || !gone {
			return err
		}
	}
	if err := authz.RevokeSubject(ctx, authzr, authz.UserObject(r.RunID.String()).String(), r.Tuples); err != nil {
		return err
	}
	if !final {
		if r.HasRun {
			metrics.ReaperRunTuplesTerminalWithTuplesTotal.Inc()
		}
		return store.MarkRunTuplesSwept(ctx, pool, r.RunID)
	}
	if err := store.DeleteRunTuples(ctx, pool, r.RunID); err != nil {
		return err
	}
	if !r.HasRun {
		metrics.ReaperRunTuplesOrphanedTotal.Inc()
	}
	return nil
}

func runPodsGone(ctx context.Context, c client.Client, runID uuid.UUID) (bool, error) {
	pods := &corev1.PodList{}
	if err := c.List(ctx, pods, client.MatchingLabels{"datuplet.io/run-id": runID.String()}); err != nil {
		return false, fmt.Errorf("list pods: %w", err)
	}
	return len(pods.Items) == 0, nil
}

// pipelineRunIsLive reports whether a PipelineRun labelled with
// run-id == runID exists in any namespace. Used by the orphan path to
// avoid deleting tuples for a run whose runs row failed to insert but
// whose K8s resources are still scheduled.
//
// Fail-open policy: on a transient API error (apiserver hiccup, cache
// stall) the caller logs + continues to the next row, leaving the
// breadcrumb in place for the NEXT sweep. Better to keep a stale tuple
// alive an extra 5 minutes than to delete a legitimate in-flight run's
// access grant on a transient failure. Steady-state operators reading
// the metrics will see the orphan-counter stay flat across the noisy
// sweep + recover the next tick.
func pipelineRunIsLive(ctx context.Context, c client.Client, runID uuid.UUID) (bool, error) {
	sel, err := labels.Parse("datuplet.io/run-id=" + runID.String())
	if err != nil {
		return false, fmt.Errorf("build label selector: %w", err)
	}
	list := &datupletv1.PipelineRunList{}
	if err := c.List(ctx, list, &client.ListOptions{LabelSelector: sel}); err != nil {
		return false, fmt.Errorf("list PipelineRuns: %w", err)
	}
	return len(list.Items) > 0, nil
}

// decodeRunTuples mirrors store.decodeAuthzTuples. Same on-wire shape as
// pkg/pipelineapi/store/run_tuples.go.
func decodeRunTuples(raw []byte) ([]authz.Tuple, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	type tupleJSON struct {
		User     string `json:"user"`
		Relation string `json:"relation"`
		Object   string `json:"object"`
	}
	var arr []tupleJSON
	if err := json.Unmarshal(raw, &arr); err != nil {
		return nil, err
	}
	out := make([]authz.Tuple, 0, len(arr))
	for _, t := range arr {
		obj, err := authz.ParseObject(t.Object)
		if err != nil {
			return nil, fmt.Errorf("parse object %q: %w", t.Object, err)
		}
		out = append(out, authz.Tuple{
			User:     t.User,
			Relation: t.Relation,
			Object:   obj,
		})
	}
	return out, nil
}
