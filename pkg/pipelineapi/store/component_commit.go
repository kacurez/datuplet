package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// Refusals of the commit protocol, matched with errors.Is. Their messages are
// for the user.
var (
	ErrRunFinished      = errors.New("the run is finished or cancelled")
	ErrProjectDeleting  = errors.New("the project is being deleted")
	ErrUnknownComponent = errors.New("the component is not in the run's pipeline")
	ErrComponentHeld    = errors.New("another run of the pipeline is not finished")
	ErrStaleEpoch       = errors.New("a later attempt, a state reset or a recovered commit replaced this one")
	ErrAlreadyCommitted = errors.New("this run already committed this component")
	ErrIntentUnresolved = errors.New("a commit is unresolved")
	ErrIntentBlocked    = errors.New("an earlier commit cannot be carried out")
	ErrIntentMismatch   = errors.New("a different commit is already prepared for this attempt")
	ErrIntentNotFound   = errors.New("no such commit is prepared: it was never prepared, or was abandoned")
	ErrIntentCompleted  = errors.New("the commit was carried out by another attempt")
	ErrInvalidResults   = errors.New("invalid commit results")
	ErrTableNotDeclared = errors.New("the table is not a table entry of the component's outputs")
	ErrIntentChanged    = errors.New("the commit was resolved or changed in the meantime; look at the state again")
	ErrRunNotStopped    = errors.New("the gateway of a finished run may still be committing")
)

// UnresolvedIntent is a commit that was prepared and neither completed nor
// abandoned.
type UnresolvedIntent struct {
	PipelineID    uuid.UUID
	PipelineName  string
	Component     string
	Blocked       bool
	BlockedReason string
	CreatedAt     time.Time
	commitproto.PreparedIntent
}

// The lock order of everything here, of UpdatePipeline and of DeletePipeline is
// project, pipeline, run, component_state. The state row serializes the attempts
// of one component; statements after its lock see what the previous holder
// committed.

// inReadCommitted runs fn in a READ COMMITTED transaction, whatever the default
// of the database or the pool is: after waiting for a lock, fn must read what the
// previous holder committed, which a snapshot taken before the wait would miss.
func inReadCommitted(ctx context.Context, pool *pgxpool.Pool, fn func(tx pgx.Tx) error) error {
	return pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, fn)
}

const activeRunPhases = `('Pending','Running')`

// lockedRun is a run's component with the project, the pipeline, the run and,
// after lockState, the state row locked.
type lockedRun struct {
	runID, pipelineID uuid.UUID
	component         string
	deleting          bool // the project is being deleted
	finished          bool
	inPipeline        bool

	epoch  int64
	holder *uuid.UUID
}

func lockRun(ctx context.Context, tx pgx.Tx, runID uuid.UUID, component string) (*lockedRun, error) {
	l := &lockedRun{runID: runID, component: component}
	var doc []byte
	err := tx.QueryRow(ctx,
		`SELECT deleting_at IS NOT NULL FROM projects WHERE id = (SELECT project_id FROM runs WHERE id = $1) FOR SHARE`, runID,
	).Scan(&l.deleting)
	if err == nil {
		err = tx.QueryRow(ctx,
			`SELECT id, doc FROM pipelines WHERE id = (SELECT pipeline_id FROM runs WHERE id = $1) FOR SHARE`, runID,
		).Scan(&l.pipelineID, &doc)
	}
	if err == nil {
		err = tx.QueryRow(ctx,
			`SELECT phase NOT IN `+activeRunPhases+` FROM runs WHERE id = $1 FOR SHARE`, runID).Scan(&l.finished)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrRunNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("lock run: %w", err)
	}
	names, err := docComponents(doc)
	if err != nil {
		return nil, err
	}
	l.inPipeline = names[component]
	return l, nil
}

// lockState locks the component's state row; without one it leaves l at epoch
// 0, which no attempt has.
func (l *lockedRun) lockState(ctx context.Context, tx pgx.Tx) error {
	err := tx.QueryRow(ctx,
		`SELECT epoch, run_id FROM component_state WHERE pipeline_id = $1 AND component = $2 FOR UPDATE`,
		l.pipelineID, l.component).Scan(&l.epoch, &l.holder)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("lock component state: %w", err)
	}
	return nil
}

// checkEpoch reports whether epoch is the component's current attempt, begun
// by this run.
func (l *lockedRun) checkEpoch(epoch int64) error {
	if epoch != l.epoch || l.holder == nil || *l.holder != l.runID {
		return ErrStaleEpoch
	}
	return nil
}

// docComponents returns the component names of a stored PipelineDoc as a set.
func docComponents(doc []byte) (map[string]bool, error) {
	list, err := componentNames(doc)
	if err != nil {
		return nil, err
	}
	names := map[string]bool{}
	for _, n := range list {
		names[n] = true
	}
	return names, nil
}

// BeginComponent starts an attempt of a run's component: it makes the run the
// component's holder and increments the epoch, which fences every earlier
// attempt. The component must be in the saved pipeline: a run does not store its
// own document, so removeComponents keeps what an unfinished run may still need. It
// changes nothing when the run already committed the component, or when it returns
// an error: the run is finished, its project is being deleted, another unfinished
// run holds the component, or the unresolved intent is blocked.
func BeginComponent(ctx context.Context, pool *pgxpool.Pool, runID uuid.UUID, component string) (*commitproto.BeginResponse, error) {
	var resp *commitproto.BeginResponse
	err := inReadCommitted(ctx, pool, func(tx pgx.Tx) error {
		l, err := lockRun(ctx, tx, runID, component)
		if err != nil {
			return err
		}
		if l.deleting {
			return ErrProjectDeleting
		}
		if l.finished {
			return ErrRunFinished
		}
		if !l.inPipeline {
			return fmt.Errorf("%w: %q", ErrUnknownComponent, component)
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO component_state(pipeline_id, component) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
			l.pipelineID, component); err != nil {
			return fmt.Errorf("insert component state: %w", err)
		}
		if err := l.lockState(ctx, tx); err != nil {
			return err
		}

		done, err := getCommit(ctx, tx, runID, component)
		if err != nil {
			return err
		}
		if done != nil {
			resp = &commitproto.BeginResponse{AlreadyCommitted: done}
			return nil
		}
		if err := l.checkHolder(ctx, tx); err != nil {
			return err
		}
		intent, err := getIntent(ctx, tx, l.pipelineID, component)
		if err != nil {
			return err
		}
		if intent != nil && intent.Blocked {
			return blockedError(intent)
		}

		resp = &commitproto.BeginResponse{}
		if intent != nil {
			resp.Recover = &intent.PreparedIntent
		}
		if err := tx.QueryRow(ctx,
			`UPDATE component_state SET epoch = epoch + 1, run_id = $3, updated_at = now()
			  WHERE pipeline_id = $1 AND component = $2
			  RETURNING epoch, checkpoints, state`,
			l.pipelineID, component, runID).Scan(&resp.Epoch, &resp.Checkpoints, &resp.State); err != nil {
			return fmt.Errorf("begin component: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return resp, nil
}

// BeginPreviewComponent answers the begin of a preview: the checkpoints and the
// state of the component in the saved pipeline the previewed document names, if
// there is one. It changes nothing, and ignores the pipeline's runs and intents.
func BeginPreviewComponent(ctx context.Context, pool *pgxpool.Pool, previewID uuid.UUID, component string) (*commitproto.BeginResponse, error) {
	p, err := GetPreviewByID(ctx, pool, previewID)
	if errors.Is(err, ErrPreviewNotFound) {
		return nil, ErrRunNotFound
	}
	if err != nil {
		return nil, err
	}
	if p.Phase != "Pending" && p.Phase != "Running" {
		return nil, ErrRunFinished
	}
	names, err := docComponents(p.Doc)
	if err != nil {
		return nil, err
	}
	if !names[component] {
		return nil, fmt.Errorf("%w: %q", ErrUnknownComponent, component)
	}
	resp := &commitproto.BeginResponse{Preview: true}
	err = pool.QueryRow(ctx,
		`SELECT s.checkpoints, s.state
		   FROM component_state s
		   JOIN pipelines pl ON pl.id = s.pipeline_id
		   JOIN previews pv ON pv.project_id = pl.project_id AND pv.doc->>'name' = pl.name
		  WHERE pv.id = $1 AND s.component = $2`, previewID, component).Scan(&resp.Checkpoints, &resp.State)
	if errors.Is(err, pgx.ErrNoRows) {
		resp.Checkpoints, resp.State = map[string]commitproto.Checkpoint{}, json.RawMessage(`{}`)
		return resp, nil
	}
	if err != nil {
		return nil, fmt.Errorf("select component state: %w", err)
	}
	return resp, nil
}

// checkHolder refuses when another run holds the component and is unfinished.
func (l *lockedRun) checkHolder(ctx context.Context, tx pgx.Tx) error {
	if l.holder == nil || *l.holder == l.runID {
		return nil
	}
	return checkRunFinished(ctx, tx, *l.holder, l.component)
}

func checkRunFinished(ctx context.Context, tx pgx.Tx, holder uuid.UUID, component string) error {
	var active bool
	if err := tx.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM runs WHERE id = $1 AND phase IN `+activeRunPhases+`)`, holder).Scan(&active); err != nil {
		return fmt.Errorf("check holding run: %w", err)
	}
	if active {
		return fmt.Errorf("%w: run %s holds component %q; wait for it or cancel it", ErrComponentHeld, holder, component)
	}
	return nil
}

// PrepareCommit stores in as the commit of the attempt epoch. From then on it
// will be carried out, by this gateway or a later one. Repeating the call with
// the same epoch and intent returns what is stored, even after a cancel.
func PrepareCommit(ctx context.Context, pool *pgxpool.Pool, runID uuid.UUID, component string, epoch int64, in commitproto.Intent) (*commitproto.PreparedIntent, error) {
	payload, err := json.Marshal(in)
	if err != nil {
		return nil, fmt.Errorf("encode intent: %w", err)
	}
	tables := make([]string, len(in.Tables))
	for i := range in.Tables {
		tables[i] = in.Tables[i].Name()
	}
	var id uuid.UUID
	err = inReadCommitted(ctx, pool, func(tx pgx.Tx) error {
		l, err := lockRun(ctx, tx, runID, component)
		if err != nil {
			return err
		}
		if err := l.lockState(ctx, tx); err != nil {
			return err
		}
		done, err := getCommit(ctx, tx, runID, component)
		if err != nil {
			return err
		}
		if done != nil {
			return ErrAlreadyCommitted
		}
		if err := l.checkEpoch(epoch); err != nil {
			return err
		}

		var (
			storedEpoch   int64
			blocked, same bool
		)
		err = tx.QueryRow(ctx,
			`SELECT id, epoch, status = 'blocked', payload::text = $3
			   FROM commit_intents WHERE pipeline_id = $1 AND component = $2`,
			l.pipelineID, component, string(payload)).Scan(&id, &storedEpoch, &blocked, &same)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
		case err != nil:
			return fmt.Errorf("select intent: %w", err)
		case blocked:
			return ErrIntentBlocked
		case storedEpoch != epoch:
			return fmt.Errorf("%w: carry out intent %s first", ErrIntentUnresolved, id)
		case !same:
			return ErrIntentMismatch
		default:
			return nil
		}

		if l.deleting {
			return ErrProjectDeleting
		}
		if l.finished {
			return ErrRunFinished
		}
		if !l.inPipeline {
			return fmt.Errorf("%w: %q", ErrUnknownComponent, component)
		}
		if err := tx.QueryRow(ctx,
			`INSERT INTO commit_intents(pipeline_id, component, run_id, epoch, tables, payload)
			 VALUES ($1, $2, $3, $4, $5, $6) RETURNING id`,
			l.pipelineID, component, runID, epoch, tables, payload).Scan(&id); err != nil {
			return fmt.Errorf("insert intent: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return commitproto.NewPreparedIntent(id, runID, epoch, in), nil
}

// CheckCommit returns nil if CompleteCommit would accept the results of the
// intent now, and otherwise its error, or ErrIntentCompleted where that is a
// no-op: the intent must be the component's and not blocked, and epoch, which
// need not be the intent's, the current one, begun by the run runID. It changes
// and locks nothing, and reads all of it in one snapshot.
func CheckCommit(ctx context.Context, pool *pgxpool.Pool, runID uuid.UUID, component string, epoch int64, intentID uuid.UUID) error {
	l := &lockedRun{runID: runID, component: component}
	intent := &UnresolvedIntent{Component: component}
	var (
		status    *string // of the intent, nil without one
		completed bool
	)
	err := pool.QueryRow(ctx,
		`SELECT pl.name, COALESCE(s.epoch, 0), s.run_id, i.status, COALESCE(i.run_id, r.id), COALESCE(i.blocked_reason, ''),
		        EXISTS (SELECT 1 FROM component_commits c JOIN runs cr ON cr.id = c.run_id
		                 WHERE c.intent_id = $3 AND c.component = $2 AND cr.pipeline_id = r.pipeline_id)
		   FROM runs r
		   JOIN pipelines pl ON pl.id = r.pipeline_id
		   LEFT JOIN component_state s ON s.pipeline_id = r.pipeline_id AND s.component = $2
		   LEFT JOIN commit_intents i ON i.id = $3 AND i.pipeline_id = r.pipeline_id AND i.component = $2
		  WHERE r.id = $1`, runID, component, intentID,
	).Scan(&intent.PipelineName, &l.epoch, &l.holder, &status, &intent.RunID, &intent.BlockedReason, &completed)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return ErrRunNotFound
	case err != nil:
		return fmt.Errorf("check commit: %w", err)
	case status == nil && completed:
		return ErrIntentCompleted
	case status == nil:
		return ErrIntentNotFound
	}
	if err := l.checkEpoch(epoch); err != nil {
		return err
	}
	if *status != "prepared" {
		return blockedError(intent)
	}
	return nil
}

// CompleteCommit resolves an intent whose tables are all committed: it advances
// the checkpoints, stores the state, records the commit under the run that
// prepared it and drops the intent. runID and epoch are the caller's, which may
// be recovering another run's intent. The caller's run may be finished: a cancel
// does not undo a prepared commit. An intent of an earlier epoch is a recovered
// one: the caller began with the checkpoints from before it, so completing it ends
// the caller's epoch too, and the caller begins again. A repeated call is a no-op.
func CompleteCommit(ctx context.Context, pool *pgxpool.Pool, runID uuid.UUID, component string, epoch int64, intentID uuid.UUID, results []commitproto.TableResult) error {
	return inReadCommitted(ctx, pool, func(tx pgx.Tx) error {
		l, err := lockRun(ctx, tx, runID, component)
		if err != nil {
			return err
		}
		if err := l.lockState(ctx, tx); err != nil {
			return err
		}
		intent, err := getIntent(ctx, tx, l.pipelineID, component)
		if err != nil {
			return err
		}
		if intent == nil || intent.IntentID != intentID {
			var completed bool
			if err := tx.QueryRow(ctx,
				`SELECT EXISTS (SELECT 1 FROM component_commits c JOIN runs r ON r.id = c.run_id
				  WHERE c.intent_id = $1 AND c.component = $2 AND r.pipeline_id = $3)`,
				intentID, component, l.pipelineID).Scan(&completed); err != nil {
				return fmt.Errorf("select component commit: %w", err)
			}
			if !completed {
				return ErrIntentNotFound
			}
			return nil
		}
		if err := l.checkEpoch(epoch); err != nil {
			return err
		}
		if intent.Blocked {
			return blockedError(intent)
		}
		if err := intent.Intent.ValidateResults(results); err != nil {
			return fmt.Errorf("%w: %w", ErrInvalidResults, err)
		}

		advance := map[string]commitproto.Checkpoint{}
		for _, in := range intent.Intent.Inputs {
			advance[in.Name] = commitproto.Checkpoint{Table: in.Table, TableUUID: in.TableUUID, SnapshotID: in.ToSnapshotID}
		}
		fence := 0
		if intent.Epoch != epoch {
			fence = 1
		}
		var state *string
		if len(intent.Intent.State) > 0 {
			s := string(intent.Intent.State)
			state = &s
		}
		record, err := json.Marshal(commitproto.CommitRecord{IntentID: intentID, Inputs: intent.Intent.Inputs, Tables: results})
		if err != nil {
			return fmt.Errorf("encode commit record: %w", err)
		}
		if _, err := tx.Exec(ctx,
			`UPDATE component_state
			    SET checkpoints = checkpoints || $3::jsonb, state = COALESCE($4::json, state),
			        version = version + 1, epoch = epoch + $5, updated_at = now()
			  WHERE pipeline_id = $1 AND component = $2`,
			l.pipelineID, component, advance, state, fence); err != nil {
			return fmt.Errorf("advance component state: %w", err)
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO component_commits(run_id, component, intent_id, result) VALUES ($1, $2, $3, $4)`,
			intent.RunID, component, intentID, record); err != nil {
			return fmt.Errorf("insert component commit: %w", err)
		}
		return deleteIntent(ctx, tx, intentID)
	})
}

// BlockIntent marks an intent that cannot be carried out. Only an operator
// resolves it, with AbandonIntent. A repeated call keeps the first reason.
func BlockIntent(ctx context.Context, pool *pgxpool.Pool, runID uuid.UUID, component string, epoch int64, intentID uuid.UUID, reason string) error {
	return inReadCommitted(ctx, pool, func(tx pgx.Tx) error {
		l, err := lockRun(ctx, tx, runID, component)
		if err != nil {
			return err
		}
		if err := l.lockState(ctx, tx); err != nil {
			return err
		}
		if err := l.checkEpoch(epoch); err != nil {
			return err
		}
		if l.finished {
			return ErrRunFinished
		}
		tag, err := tx.Exec(ctx,
			`UPDATE commit_intents
			    SET blocked_reason = CASE status WHEN 'blocked' THEN blocked_reason ELSE $4 END,
			        status = 'blocked', updated_at = now()
			  WHERE id = $1 AND pipeline_id = $2 AND component = $3`,
			intentID, l.pipelineID, component, reason)
		if err != nil {
			return fmt.Errorf("block intent: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrIntentNotFound
		}
		return nil
	})
}

// CheckAbandon returns the error AbandonIntent would, and changes nothing.
func CheckAbandon(ctx context.Context, pool *pgxpool.Pool, seen *UnresolvedIntent) error {
	return inReadCommitted(ctx, pool, func(tx pgx.Tx) error { return lockForAbandon(ctx, tx, seen) })
}

// AbandonIntent drops an unresolved intent, prepared or blocked, without
// advancing anything. Tables of it that were committed stay committed. It
// refuses with ErrIntentChanged when the intent is no longer the one seen, with
// ErrComponentHeld while the run that holds the component is unfinished, and with
// ErrRunNotStopped while the gateway of a finished run may still be committing.
func AbandonIntent(ctx context.Context, pool *pgxpool.Pool, seen *UnresolvedIntent) error {
	return inReadCommitted(ctx, pool, func(tx pgx.Tx) error {
		if err := lockForAbandon(ctx, tx, seen); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`UPDATE component_state SET epoch = epoch + 1, updated_at = now()
			  WHERE pipeline_id = $1 AND component = $2`, seen.PipelineID, seen.Component); err != nil {
			return fmt.Errorf("fence component: %w", err)
		}
		return deleteIntent(ctx, tx, seen.IntentID)
	})
}

// lockForAbandon locks the component's state row and checks that the intent
// seen can be dropped.
func lockForAbandon(ctx context.Context, tx pgx.Tx, seen *UnresolvedIntent) error {
	var (
		holder *uuid.UUID
		begun  time.Time // nothing but a begin updates the row while an intent is unresolved
	)
	err := tx.QueryRow(ctx,
		`SELECT run_id, updated_at FROM component_state WHERE pipeline_id = $1 AND component = $2 FOR UPDATE`,
		seen.PipelineID, seen.Component).Scan(&holder, &begun)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrIntentChanged
	}
	if err != nil {
		return fmt.Errorf("lock component state: %w", err)
	}
	intent, err := getIntent(ctx, tx, seen.PipelineID, seen.Component)
	if err != nil {
		return err
	}
	if intent == nil || intent.IntentID != seen.IntentID || intent.Blocked != seen.Blocked {
		return ErrIntentChanged
	}
	if holder != nil {
		if err := checkRunFinished(ctx, tx, *holder, seen.Component); err != nil {
			return err
		}
	}
	// The phase of a cancelled run is final at once, while its gateway may live on
	// with grants that could not be revoked. The reaper drops the run_tuples row
	// after its final sweep, once the pods are gone. Every run that may have begun
	// the component counts, not only the last one: each was given the intent.
	var run uuid.UUID
	err = tx.QueryRow(ctx,
		`SELECT r.id FROM runs r JOIN run_tuples t ON t.run_id = r.id
		  WHERE r.pipeline_id = $1 AND r.created_at <= $2 AND r.phase NOT IN `+activeRunPhases+`
		  ORDER BY r.created_at DESC LIMIT 1`, seen.PipelineID, begun).Scan(&run)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("check run grants: %w", err)
	}
	return fmt.Errorf("%w: run %s; try again later. It is possible once the run's pods are gone and its access is revoked, "+
		"which is checked every few minutes; the pods of a run that was not cancelled are removed about an hour after it ended", ErrRunNotStopped, run)
}

// ResetComponentState clears the checkpoints and the state of a pipeline's
// component, or of all of them when component is empty, and returns how many it
// reset. It refuses while one of them has an unresolved intent. An attempt that
// is running keeps reading, but the new epoch refuses its prepare.
func ResetComponentState(ctx context.Context, pool *pgxpool.Pool, pipelineID uuid.UUID, component string) (int64, error) {
	var n int64
	err := inReadCommitted(ctx, pool, func(tx pgx.Tx) error {
		// The lock keeps out a begin, which may be about to insert a state row
		// that does not exist yet to be locked.
		var name string
		err := tx.QueryRow(ctx, `SELECT name FROM pipelines WHERE id = $1 FOR NO KEY UPDATE`, pipelineID).Scan(&name)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrPipelineNotFound
		}
		if err != nil {
			return fmt.Errorf("lock pipeline: %w", err)
		}
		if _, err := tx.Exec(ctx,
			`SELECT 1 FROM component_state WHERE pipeline_id = $1 AND ($2 = '' OR component = $2)
			  ORDER BY component FOR UPDATE`, pipelineID, component); err != nil {
			return fmt.Errorf("lock component state: %w", err)
		}
		unresolved, err := unresolvedComponents(ctx, tx, pipelineID)
		if err != nil {
			return err
		}
		for _, c := range unresolved {
			if component == "" || c == component {
				return unresolvedError(c, name)
			}
		}
		tag, err := tx.Exec(ctx,
			`UPDATE component_state
			    SET checkpoints = '{}', state = '{}', version = version + 1, epoch = epoch + 1, updated_at = now()
			  WHERE pipeline_id = $1 AND ($2 = '' OR component = $2)`, pipelineID, component)
		if err != nil {
			return fmt.Errorf("reset component state: %w", err)
		}
		n = tag.RowsAffected()
		return nil
	})
	return n, err
}

// ListUnresolvedIntents returns the unresolved intents of a pipeline, blocked
// ones included, by component name.
func ListUnresolvedIntents(ctx context.Context, pool *pgxpool.Pool, pipelineID uuid.UUID) ([]*UnresolvedIntent, error) {
	return queryIntents(ctx, pool, `WHERE i.pipeline_id = $1 ORDER BY i.component`, pipelineID)
}

// UnresolvedIntentsForTable returns the unresolved intents, blocked ones
// included, that write a table of the project.
func UnresolvedIntentsForTable(ctx context.Context, pool *pgxpool.Pool, projectID uuid.UUID, namespace, table string) ([]*UnresolvedIntent, error) {
	return queryIntents(ctx, pool, `WHERE pl.project_id = $1 AND i.tables @> ARRAY[$2]::text[] ORDER BY i.created_at, i.id`,
		projectID, namespace+"."+table)
}

// TableUnresolved says, for a component of the run that declares the table as
// an output, how the project's unresolved intents hold the table: "" for none,
// else commitproto.TablePrepared or TableBlocked. It refuses a component that is
// not in the run's pipeline and a table that is not a table entry of its outputs,
// which are the ones the gateway maintains.
func TableUnresolved(ctx context.Context, pool *pgxpool.Pool, runID uuid.UUID, component, namespace, table string) (string, error) {
	var (
		projectID uuid.UUID
		raw       []byte
	)
	err := pool.QueryRow(ctx,
		`SELECT r.project_id, p.doc FROM runs r JOIN pipelines p ON p.id = r.pipeline_id WHERE r.id = $1`, runID,
	).Scan(&projectID, &raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrRunNotFound
	}
	if err != nil {
		return "", fmt.Errorf("select run pipeline: %w", err)
	}
	outputs, ok, err := componentOutputs(raw, component)
	if err != nil {
		return "", err
	}
	if !ok {
		return "", fmt.Errorf("%w: %q", ErrUnknownComponent, component)
	}
	if !slices.ContainsFunc(outputs, func(o iospec.Output) bool {
		b, t := o.BucketAndTable()
		return t != "" && b == namespace && t == table
	}) {
		return "", fmt.Errorf("%w: %s.%s, component %q", ErrTableNotDeclared, namespace, table, component)
	}
	intents, err := UnresolvedIntentsForTable(ctx, pool, projectID, namespace, table)
	if err != nil || len(intents) == 0 {
		return "", err
	}
	if slices.ContainsFunc(intents, func(i *UnresolvedIntent) bool { return i.Blocked }) {
		return commitproto.TableBlocked, nil
	}
	return commitproto.TablePrepared, nil
}

// componentOutputs returns the outputs of a component of a stored PipelineDoc;
// ok is false if there is no such component.
func componentOutputs(doc []byte, component string) (outputs []iospec.Output, ok bool, err error) {
	var d struct {
		Stages []struct {
			Components []struct {
				Name    string          `json:"name"`
				Outputs []iospec.Output `json:"outputs"`
			} `json:"components"`
		} `json:"stages"`
	}
	if err := json.Unmarshal(doc, &d); err != nil {
		return nil, false, fmt.Errorf("decode pipeline doc: %w", err)
	}
	for _, s := range d.Stages {
		for _, c := range s.Components {
			if c.Name == component {
				return c.Outputs, true, nil
			}
		}
	}
	return nil, false, nil
}

type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func queryIntents(ctx context.Context, q querier, where string, args ...any) ([]*UnresolvedIntent, error) {
	rows, err := q.Query(ctx,
		`SELECT i.id, i.pipeline_id, pl.name, i.component, i.run_id, i.epoch, i.status = 'blocked',
		        i.blocked_reason, i.created_at, i.payload
		   FROM commit_intents i JOIN pipelines pl ON pl.id = i.pipeline_id `+where, args...)
	if err != nil {
		return nil, fmt.Errorf("query intents: %w", err)
	}
	defer rows.Close()
	var out []*UnresolvedIntent
	for rows.Next() {
		var (
			u         UnresolvedIntent
			id, runID uuid.UUID
			epoch     int64
			payload   []byte
			in        commitproto.Intent
		)
		if err := rows.Scan(&id, &u.PipelineID, &u.PipelineName, &u.Component, &runID, &epoch, &u.Blocked,
			&u.BlockedReason, &u.CreatedAt, &payload); err != nil {
			return nil, fmt.Errorf("scan intent: %w", err)
		}
		if err := json.Unmarshal(payload, &in); err != nil {
			return nil, fmt.Errorf("decode intent %s: %w", id, err)
		}
		u.PreparedIntent = *commitproto.NewPreparedIntent(id, runID, epoch, in)
		out = append(out, &u)
	}
	return out, rows.Err()
}

// getIntent returns the component's unresolved intent, or nil.
func getIntent(ctx context.Context, tx pgx.Tx, pipelineID uuid.UUID, component string) (*UnresolvedIntent, error) {
	found, err := queryIntents(ctx, tx, `WHERE i.pipeline_id = $1 AND i.component = $2`, pipelineID, component)
	if err != nil || len(found) == 0 {
		return nil, err
	}
	return found[0], nil
}

func deleteIntent(ctx context.Context, tx pgx.Tx, id uuid.UUID) error {
	if _, err := tx.Exec(ctx, `DELETE FROM commit_intents WHERE id = $1`, id); err != nil {
		return fmt.Errorf("delete intent: %w", err)
	}
	return nil
}

// getCommit returns what the run's component committed, or nil.
func getCommit(ctx context.Context, tx pgx.Tx, runID uuid.UUID, component string) (*commitproto.CommitRecord, error) {
	var raw []byte
	err := tx.QueryRow(ctx,
		`SELECT result FROM component_commits WHERE run_id = $1 AND component = $2`, runID, component).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("select component commit: %w", err)
	}
	rec := &commitproto.CommitRecord{}
	if err := json.Unmarshal(raw, rec); err != nil {
		return nil, fmt.Errorf("decode component commit: %w", err)
	}
	return rec, nil
}

// StartProjectDeletion marks a project as being deleted, which refuses every
// begin and prepare in it from then on. It returns ErrIntentUnresolved, and marks
// nothing, while a pipeline of the project has an unresolved intent: a prepare
// holds the project's lock, so none slips in between the check and the mark. The
// mark lasts until the project is deleted; repeating the call is a no-op.
func StartProjectDeletion(ctx context.Context, pool *pgxpool.Pool, projectID uuid.UUID) error {
	return inReadCommitted(ctx, pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `SELECT 1 FROM projects WHERE id = $1 FOR NO KEY UPDATE`, projectID)
		if err != nil {
			return fmt.Errorf("lock project: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrProjectNotFound
		}
		found, err := queryIntents(ctx, tx, `WHERE pl.project_id = $1 ORDER BY pl.name, i.component`, projectID)
		if err != nil {
			return err
		}
		if len(found) > 0 {
			return unresolvedError(found[0].Component, found[0].PipelineName)
		}
		if _, err := tx.Exec(ctx,
			`UPDATE projects SET deleting_at = COALESCE(deleting_at, now()) WHERE id = $1`, projectID); err != nil {
			return fmt.Errorf("mark project: %w", err)
		}
		return nil
	})
}

// unresolvedComponents returns the components of a pipeline that have an
// unresolved intent.
func unresolvedComponents(ctx context.Context, tx pgx.Tx, pipelineID uuid.UUID) ([]string, error) {
	rows, err := tx.Query(ctx,
		`SELECT component FROM commit_intents WHERE pipeline_id = $1 ORDER BY component`, pipelineID)
	if err != nil {
		return nil, fmt.Errorf("query unresolved components: %w", err)
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("query unresolved components: %w", err)
	}
	return names, nil
}

// removeComponents drops the state of the components that keep, the names in
// the document being saved, leaves out: one that is added again later starts
// anew. It refuses with ErrIntentUnresolved while one of them has an unresolved
// intent, and with ErrComponentHeld while a run of the pipeline is unfinished and
// one of them has begun, in that run or before: the run may begin it (again). tx
// holds the pipeline's lock, which keeps out begin and prepare.
func removeComponents(ctx context.Context, tx pgx.Tx, pipelineID uuid.UUID, pipeline string, keep map[string]bool) error {
	unresolved, err := unresolvedComponents(ctx, tx, pipelineID)
	if err != nil {
		return err
	}
	for _, c := range unresolved {
		if !keep[c] {
			return unresolvedError(c, pipeline)
		}
	}
	names := make([]string, 0, len(keep))
	for c := range keep {
		names = append(names, c)
	}
	var (
		component string
		run       uuid.UUID
	)
	err = tx.QueryRow(ctx,
		`SELECT s.component, r.id
		   FROM component_state s JOIN runs r ON r.pipeline_id = s.pipeline_id AND r.phase IN `+activeRunPhases+`
		  WHERE s.pipeline_id = $1 AND s.component <> ALL($2) AND s.run_id IS NOT NULL
		  ORDER BY s.component, r.created_at LIMIT 1`, pipelineID, names).Scan(&component, &run)
	if err == nil {
		return fmt.Errorf("%w: component %q cannot be removed or renamed before run %s is finished; wait for it or cancel it",
			ErrComponentHeld, component, run)
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("check unfinished runs: %w", err)
	}
	if _, err := tx.Exec(ctx,
		`DELETE FROM component_state WHERE pipeline_id = $1 AND component <> ALL($2)`, pipelineID, names); err != nil {
		return fmt.Errorf("delete component state: %w", err)
	}
	return nil
}

func unresolvedError(component, pipeline string) error {
	return fmt.Errorf("%w: component %q prepared a commit that is not carried out yet; run the pipeline once, or abandon it with `datuplet pipeline state %s --component %s --abandon`",
		ErrIntentUnresolved, component, pipeline, component)
}

func blockedError(i *UnresolvedIntent) error {
	return fmt.Errorf("%w: component %q, run %s: %s; resolve it with `datuplet pipeline state %s --component %s --abandon`",
		ErrIntentBlocked, i.Component, i.RunID, i.BlockedReason, i.PipelineName, i.Component)
}
