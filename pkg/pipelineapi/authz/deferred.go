package authz

import (
	"context"
	"fmt"
	"log"
	"sync/atomic"
	"time"
)

// ErrAuthzNotReady is returned by Deferred until the model is resolved. It
// wraps ErrAuthzUnavailable, so handlers map it to 503.
var ErrAuthzNotReady = fmt.Errorf("%w: authorization not ready", ErrAuthzUnavailable)

// Deferred is an Authorizer and ServerAdminChecker that fails every call with
// ErrAuthzNotReady until Run has connected to OpenFGA.
type Deferred struct {
	live  atomic.Pointer[liveAuthz]
	ready chan struct{}
}

type liveAuthz struct {
	Authorizer
	ServerAdminChecker
}

var (
	_ Authorizer         = (*Deferred)(nil)
	_ ServerAdminChecker = (*Deferred)(nil)
)

func NewDeferred() *Deferred { return &Deferred{ready: make(chan struct{})} }

// Run calls connect until it succeeds or ctx is done, doubling the delay
// between attempts from minBackoff up to maxBackoff. Call it once.
func (d *Deferred) Run(ctx context.Context, connect func(context.Context) (*OpenFGAAuthorizer, error), minBackoff, maxBackoff time.Duration) {
	lastReason := ""
	for backoff := minBackoff; ; backoff = min(2*backoff, maxBackoff) {
		a, err := connect(ctx)
		if err == nil {
			d.live.Store(&liveAuthz{a, NewServerAdmin(a, a.apiURL, a.apiKey, a.storeID)})
			close(d.ready)
			log.Printf("authz: ready (openfga %s, store=%s, model=%s)", a.apiURL, a.storeID, a.modelID)
			return
		}
		if ctx.Err() != nil {
			return
		}
		if reason := err.Error(); reason != lastReason {
			log.Printf("authz: not ready, retrying: %s", reason)
			lastReason = reason
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
	}
}

// Ready is closed once authorization works.
func (d *Deferred) Ready() <-chan struct{} { return d.ready }

func (d *Deferred) Check(ctx context.Context, user, relation string, obj Object) (bool, error) {
	l := d.live.Load()
	if l == nil {
		return false, ErrAuthzNotReady
	}
	return l.Check(ctx, user, relation, obj)
}

func (d *Deferred) BatchCheck(ctx context.Context, queries []CheckQuery) ([]bool, []error) {
	l := d.live.Load()
	if l == nil {
		errs := make([]error, len(queries))
		for i := range errs {
			errs[i] = ErrAuthzNotReady
		}
		return make([]bool, len(queries)), errs
	}
	return l.BatchCheck(ctx, queries)
}

func (d *Deferred) ListObjects(ctx context.Context, user, relation string, objType ObjectType) ([]Object, error) {
	l := d.live.Load()
	if l == nil {
		return nil, ErrAuthzNotReady
	}
	return l.ListObjects(ctx, user, relation, objType)
}

func (d *Deferred) WriteTuples(ctx context.Context, tuples []Tuple) error {
	l := d.live.Load()
	if l == nil {
		return ErrAuthzNotReady
	}
	return l.WriteTuples(ctx, tuples)
}

func (d *Deferred) DeleteTuples(ctx context.Context, tuples []Tuple) error {
	l := d.live.Load()
	if l == nil {
		return ErrAuthzNotReady
	}
	return l.DeleteTuples(ctx, tuples)
}

func (d *Deferred) SweepSubject(ctx context.Context, user string) (bool, error) {
	l := d.live.Load()
	if l == nil {
		return false, ErrAuthzNotReady
	}
	return l.SweepSubject(ctx, user)
}

func (d *Deferred) ServerObject(ctx context.Context) (string, error) {
	l := d.live.Load()
	if l == nil {
		return "", ErrAuthzNotReady
	}
	return l.ServerObject(ctx)
}

func (d *Deferred) IsServerAdmin(ctx context.Context, userUUID string) (bool, error) {
	l := d.live.Load()
	if l == nil {
		return false, ErrAuthzNotReady
	}
	return l.IsServerAdmin(ctx, userUUID)
}
