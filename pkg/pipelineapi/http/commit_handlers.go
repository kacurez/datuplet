package http

import (
	"context"
	"errors"
	"log"
	"net/http"
	"strings"

	"github.com/google/uuid"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/pipelineapi/store"
	"github.com/datuplet/datuplet/pkg/pipelineapi/tokens"
)

const (
	// heldRetryAfter is the Retry-After of KindComponentHeld, in seconds. It is
	// about how long the observer takes to record that a run has finished.
	heldRetryAfter = "5"

	maxBlockReasonBytes = 4 << 10
)

// registerCommitRoutes registers the commit protocol the Data Gateway speaks.
// Every route is authenticated by the run token alone, which must be the one of
// the run in the path. None of them uses OpenFGA, so they do not wait for it.
func (s *Server) registerCommitRoutes(mux *http.ServeMux) {
	route := func(op string, fn func(w http.ResponseWriter, r *http.Request, runID uuid.UUID, component string)) {
		mux.HandleFunc("POST "+commitproto.RoutePrefix+"/{run_id}/components/{component}/"+op,
			func(w http.ResponseWriter, r *http.Request) {
				if runID, ok := s.authenticateRun(w, r); ok {
					fn(w, r, runID, r.PathValue("component"))
				}
			})
	}
	route("begin", s.handleCommitBegin)
	route("prepare", s.handleCommitPrepare)
	route("check", s.handleCommitCheck)
	route("complete", s.handleCommitComplete)
	route("block", s.handleCommitBlock)
	route("unresolved", s.handleCommitUnresolved)
}

func (s *Server) authenticateRun(w http.ResponseWriter, r *http.Request) (uuid.UUID, bool) {
	scheme, raw, _ := strings.Cut(r.Header.Get("Authorization"), " ")
	if !strings.EqualFold(scheme, "bearer") {
		writeCommitError(w, http.StatusUnauthorized, commitproto.KindUnauthorized, "a run token is required")
		return uuid.Nil, false
	}
	tokenRun, err := tokens.VerifyRunToken(s.signer, strings.TrimSpace(raw))
	if err != nil {
		log.Printf("commit protocol: %s: %v", r.URL.Path, err)
		writeCommitError(w, http.StatusUnauthorized, commitproto.KindUnauthorized, "invalid run token")
		return uuid.Nil, false
	}
	if pathRun, err := uuid.Parse(r.PathValue("run_id")); err != nil || pathRun != tokenRun {
		writeCommitError(w, http.StatusForbidden, commitproto.KindUnauthorized, "the run token is not of this run")
		return uuid.Nil, false
	}
	return tokenRun, true
}

func (s *Server) handleCommitBegin(w http.ResponseWriter, r *http.Request, runID uuid.UUID, component string) {
	resp, err := store.BeginComponent(r.Context(), s.db, runID, component)
	if errors.Is(err, store.ErrRunNotFound) {
		resp, err = store.BeginPreviewComponent(r.Context(), s.db, runID, component)
	}
	if err == nil {
		err = s.setFullRefresh(r.Context(), runID, resp)
	}
	if err != nil {
		s.writeCommitFailure(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleCommitPrepare(w http.ResponseWriter, r *http.Request, runID uuid.UUID, component string) {
	var req commitproto.PrepareRequest
	if !decodeCommitRequest(w, r, commitproto.MaxPrepareBytes, &req) {
		return
	}
	if req.Intent == nil {
		writeCommitError(w, http.StatusBadRequest, commitproto.KindInvalidRequest, "intent is required")
		return
	}
	if err := req.Intent.Validate(); err != nil {
		writeCommitError(w, http.StatusBadRequest, commitproto.KindInvalidRequest, "intent: "+err.Error())
		return
	}
	resp, err := store.PrepareCommit(r.Context(), s.db, runID, component, req.Epoch, *req.Intent)
	if err != nil {
		s.writeCommitFailure(w, r, s.previewReadOnly(r.Context(), runID, err))
		return
	}
	writeJSON(w, http.StatusOK, commitproto.PrepareResponse{IntentID: resp.IntentID, Epoch: resp.Epoch, CommitKeys: resp.CommitKeys})
}

// handleCommitCheck tells the gateway whether it may still make the catalog
// commits of an intent. It reads only.
func (s *Server) handleCommitCheck(w http.ResponseWriter, r *http.Request, runID uuid.UUID, component string) {
	var req commitproto.CheckRequest
	if !decodeCommitRequest(w, r, commitproto.MaxCompleteBytes, &req) {
		return
	}
	s.writeCommitOutcome(w, r, runID, store.CheckCommit(r.Context(), s.db, runID, component, req.Epoch, req.IntentID))
}

func (s *Server) handleCommitComplete(w http.ResponseWriter, r *http.Request, runID uuid.UUID, component string) {
	var req commitproto.CompleteRequest
	if !decodeCommitRequest(w, r, commitproto.MaxCompleteBytes, &req) {
		return
	}
	err := store.CompleteCommit(r.Context(), s.db, runID, component, req.Epoch, req.IntentID, req.Tables)
	s.writeCommitOutcome(w, r, runID, err)
}

func (s *Server) handleCommitBlock(w http.ResponseWriter, r *http.Request, runID uuid.UUID, component string) {
	var req commitproto.BlockRequest
	if !decodeCommitRequest(w, r, commitproto.MaxCompleteBytes, &req) {
		return
	}
	if req.Reason == "" {
		writeCommitError(w, http.StatusBadRequest, commitproto.KindInvalidRequest, "reason is required")
		return
	}
	// The reason quotes errors of other systems. It is cut, not refused: the
	// intent has to be blocked.
	reason := strings.ReplaceAll(req.Reason, "\x00", "")
	if len(reason) > maxBlockReasonBytes {
		reason = strings.ToValidUTF8(reason[:maxBlockReasonBytes], "")
	}
	err := store.BlockIntent(r.Context(), s.db, runID, component, req.Epoch, req.IntentID, reason)
	s.writeCommitOutcome(w, r, runID, err)
}

// handleCommitUnresolved tells the gateway whether maintenance may delete from
// a table. It reads only, so any phase of the run may ask. The intent may be
// another pipeline's, so the answer does not say whose it is.
func (s *Server) handleCommitUnresolved(w http.ResponseWriter, r *http.Request, runID uuid.UUID, component string) {
	var req commitproto.UnresolvedRequest
	if !decodeCommitRequest(w, r, commitproto.MaxCompleteBytes, &req) {
		return
	}
	if req.Namespace == "" || req.Table == "" {
		writeCommitError(w, http.StatusBadRequest, commitproto.KindInvalidRequest, "namespace and table are required")
		return
	}
	state, err := store.TableUnresolved(r.Context(), s.db, runID, component, req.Namespace, req.Table)
	if err != nil {
		s.writeCommitFailure(w, r, s.previewReadOnly(r.Context(), runID, err))
		return
	}
	writeJSON(w, http.StatusOK, commitproto.UnresolvedResponse{Clear: state == "", State: state})
}

func (s *Server) writeCommitOutcome(w http.ResponseWriter, r *http.Request, runID uuid.UUID, err error) {
	if err != nil {
		s.writeCommitFailure(w, r, s.previewReadOnly(r.Context(), runID, err))
		return
	}
	writeJSON(w, http.StatusOK, commitproto.OKResponse{OK: true})
}

var errPreviewReadOnly = errors.New("a preview commits to its scratch tables without this protocol")

// previewReadOnly returns errPreviewReadOnly when err says that there is no
// such run because the id is a preview's, else err.
func (s *Server) previewReadOnly(ctx context.Context, id uuid.UUID, err error) error {
	if !errors.Is(err, store.ErrRunNotFound) {
		return err
	}
	_, perr := store.GetPreviewByID(ctx, s.db, id)
	switch {
	case perr == nil:
		return errPreviewReadOnly
	case errors.Is(perr, store.ErrPreviewNotFound):
		return err
	}
	return perr
}

func decodeCommitRequest(w http.ResponseWriter, r *http.Request, limit int64, dst any) bool {
	err := commitproto.Decode(http.MaxBytesReader(w, r.Body, limit), dst)
	if err == nil {
		return true
	}
	status := http.StatusBadRequest
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) || errors.Is(err, commitproto.ErrTooLarge) {
		status = http.StatusRequestEntityTooLarge
	}
	writeCommitError(w, status, commitproto.KindInvalidRequest, "request body: "+err.Error())
	return false
}

var commitFailures = []struct {
	err    error
	status int
	kind   string
}{
	{store.ErrRunNotFound, http.StatusNotFound, commitproto.KindUnknownRun},
	{store.ErrUnknownComponent, http.StatusNotFound, commitproto.KindUnknownComponent},
	{store.ErrTableNotDeclared, http.StatusForbidden, commitproto.KindTableNotDeclared},
	{store.ErrInvalidResults, http.StatusBadRequest, commitproto.KindInvalidRequest},
	{store.ErrRunFinished, http.StatusConflict, commitproto.KindRunFinished},
	{store.ErrProjectDeleting, http.StatusConflict, commitproto.KindRunFinished},
	{store.ErrComponentHeld, http.StatusConflict, commitproto.KindComponentHeld},
	{store.ErrStaleEpoch, http.StatusConflict, commitproto.KindStaleEpoch},
	{store.ErrAlreadyCommitted, http.StatusConflict, commitproto.KindAlreadyCommitted},
	{store.ErrIntentUnresolved, http.StatusConflict, commitproto.KindIntentUnresolved},
	{store.ErrIntentBlocked, http.StatusConflict, commitproto.KindIntentBlocked},
	{store.ErrIntentMismatch, http.StatusConflict, commitproto.KindIntentMismatch},
	{store.ErrIntentNotFound, http.StatusConflict, commitproto.KindUnknownIntent},
	{store.ErrIntentCompleted, http.StatusConflict, commitproto.KindIntentCompleted},
	{errPreviewReadOnly, http.StatusConflict, commitproto.KindPreviewIsReadOnly},
}

func (s *Server) writeCommitFailure(w http.ResponseWriter, r *http.Request, err error) {
	for _, f := range commitFailures {
		if errors.Is(err, f.err) {
			if f.kind == commitproto.KindComponentHeld {
				w.Header().Set("Retry-After", heldRetryAfter)
			}
			writeCommitError(w, f.status, f.kind, err.Error())
			return
		}
	}
	log.Printf("commit protocol: %s: %v", r.URL.Path, err)
	writeCommitError(w, http.StatusInternalServerError, commitproto.KindInternal, "internal error, retry")
}

func writeCommitError(w http.ResponseWriter, status int, kind, msg string) {
	writeJSON(w, status, commitproto.ErrorResponse{Error: msg, Kind: kind})
}
