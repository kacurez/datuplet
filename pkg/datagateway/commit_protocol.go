package datagateway

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/datuplet/datuplet/pkg/commitproto"
)

// commitProtocol is the commit protocol of pkg/commitproto for the gateway's
// run and component. A *commitproto.Refusal is a definitive answer;
// errNoAnswer means that the request may or may not have taken effect.
type commitProtocol interface {
	Begin(ctx context.Context) (*commitproto.BeginResponse, error)
	Prepare(ctx context.Context, req commitproto.PrepareRequest) (*commitproto.PrepareResponse, error)
	Complete(ctx context.Context, req commitproto.CompleteRequest) error
	Block(ctx context.Context, req commitproto.BlockRequest) error
	Unresolved(ctx context.Context, req commitproto.UnresolvedRequest) (*commitproto.UnresolvedResponse, error)
}

// errNoAnswer wraps the last failure of a request that pipeline-api did not
// answer within the time it is retried for.
var errNoAnswer = errors.New("pipeline-api did not answer")

const (
	protocolRequestTimeout = time.Minute     // one request
	protocolRetryFor       = 2 * time.Minute // transport errors and 5xx
	protocolHeldFor        = 5 * time.Minute // see commitproto.BeginResponse
	protocolMinBackoff     = 500 * time.Millisecond
	protocolMaxBackoff     = 10 * time.Second

	jwksPath = "/api/v1/auth/jwks.json"
)

// protocolClient speaks the protocol to pipeline-api.
type protocolClient struct {
	base  string // URL of the run's component
	token string // the run token
	http  *http.Client

	retryFor, heldFor, minBackoff time.Duration
}

// newProtocolClient returns the client for the pipeline-api that serves
// jwksURL, whose keys validated the run token.
func newProtocolClient(jwksURL, token, runID, component string) *protocolClient {
	return &protocolClient{
		base: strings.TrimSuffix(strings.TrimSuffix(jwksURL, jwksPath), "/") +
			commitproto.RoutePrefix + "/" + url.PathEscape(runID) + "/components/" + url.PathEscape(component) + "/",
		token: token,
		http: &http.Client{
			Timeout:       protocolRequestTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		retryFor: protocolRetryFor, heldFor: protocolHeldFor, minBackoff: protocolMinBackoff,
	}
}

func (c *protocolClient) Begin(ctx context.Context) (*commitproto.BeginResponse, error) {
	resp := &commitproto.BeginResponse{}
	return resp, c.call(ctx, "begin", nil, resp)
}

func (c *protocolClient) Prepare(ctx context.Context, req commitproto.PrepareRequest) (*commitproto.PrepareResponse, error) {
	resp := &commitproto.PrepareResponse{}
	return resp, c.call(ctx, "prepare", req, resp)
}

func (c *protocolClient) Complete(ctx context.Context, req commitproto.CompleteRequest) error {
	return c.call(ctx, "complete", req, &commitproto.OKResponse{})
}

func (c *protocolClient) Block(ctx context.Context, req commitproto.BlockRequest) error {
	return c.call(ctx, "block", req, &commitproto.OKResponse{})
}

func (c *protocolClient) Unresolved(ctx context.Context, req commitproto.UnresolvedRequest) (*commitproto.UnresolvedResponse, error) {
	resp := &commitproto.UnresolvedResponse{}
	return resp, c.call(ctx, "unresolved", req, resp)
}

// call posts body and decodes a 200 into dst. It repeats the request, all of
// which are idempotent, while pipeline-api cannot be reached or answers with a
// 5xx, and while another run holds the component.
func (c *protocolClient) call(ctx context.Context, op string, body, dst any) error {
	var payload []byte
	if body != nil {
		var err error
		if payload, err = json.Marshal(body); err != nil {
			return fmt.Errorf("commit protocol %s: %w", op, err)
		}
	}
	if len(payload) > commitproto.MaxPrepareBytes {
		return &commitproto.Refusal{Kind: commitproto.KindInvalidRequest,
			Message: fmt.Sprintf("the record of the commit has %d bytes, the limit is %d: write fewer files or partitions in one run", len(payload), commitproto.MaxPrepareBytes)}
	}
	start, backoff := time.Now(), c.minBackoff
	for {
		wait, err := c.post(ctx, op, payload, dst)
		if err == nil {
			return nil
		}
		limit := c.retryFor
		if kind := commitproto.KindOf(err); kind == commitproto.KindComponentHeld {
			limit = c.heldFor
		} else if !errors.Is(err, errNoAnswer) {
			return fmt.Errorf("commit protocol %s: %w", op, err)
		}
		wait = max(wait, backoff)
		if ctx.Err() != nil || time.Since(start)+wait > limit {
			return fmt.Errorf("commit protocol %s: %w", op, err)
		}
		log.Printf("commit protocol %s: %v; retrying in %s", op, err, wait)
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return fmt.Errorf("commit protocol %s: %w: %w", op, ctx.Err(), err)
		}
		backoff = min(2*backoff, protocolMaxBackoff)
	}
}

// post makes one request. retryAfter is what the answer asks for.
func (c *protocolClient) post(ctx context.Context, op string, payload []byte, dst any) (retryAfter time.Duration, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+op, bytes.NewReader(payload))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, fmt.Errorf("%w: %w", errNoAnswer, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		if err := commitproto.Decode(resp.Body, dst); err != nil {
			return 0, fmt.Errorf("%w: read the answer: %w", errNoAnswer, err)
		}
		return 0, nil
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	var refusal commitproto.ErrorResponse
	_ = json.Unmarshal(raw, &refusal) // not the protocol's answer then
	message := cmp.Or(refusal.Error, "HTTP "+resp.Status)
	if resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests || refusal.Kind == commitproto.KindInternal {
		return 0, fmt.Errorf("%w: %s", errNoAnswer, message)
	}
	seconds, _ := strconv.Atoi(resp.Header.Get("Retry-After"))
	return time.Duration(seconds) * time.Second, &commitproto.Refusal{Kind: refusal.Kind, Message: message}
}

// bootError is a boot failure that the component gets with the gRPC code: it
// is not one of the platform.
type bootError struct {
	error
	code codes.Code
}

func (e bootError) Unwrap() error { return e.error }

// bootUserError is a boot failure the user has to fix.
func bootUserError(err error) error { return bootError{err, codes.FailedPrecondition} }

// bootCode returns the code of the bootError err wraps, else Unavailable.
func bootCode(err error) codes.Code {
	var e bootError
	if errors.As(err, &e) {
		return e.code
	}
	return codes.Unavailable
}

// IsAlreadyCommitted reports whether err, of NewServerV2, says that the run's
// component committed in an earlier attempt: there is nothing left to do. The
// component gets it as AlreadyExists, which the SDK ends it successfully for.
func IsAlreadyCommitted(err error) bool { return bootCode(err) == codes.AlreadyExists }

// beginSession begins the component's attempt before the gateway serves
// anything. It ends early when the run is cancelled.
func (s *ServerV2) beginSession() error {
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	go func() {
		if WatchCancelAnnotation(ctx, s.config.PodAnnotationsPath, s.config.CancelPollInterval) == nil {
			cancel(errRunCancelled)
		}
	}()
	err := s.begin(ctx)
	if err != nil && ctx.Err() != nil {
		return fmt.Errorf("%w: %w", context.Cause(ctx), err)
	}
	return err
}

// begin claims the component. A commit that an earlier attempt or run left
// unfinished is carried out first, and ends the epoch: then it begins again.
func (s *ServerV2) begin(ctx context.Context) error {
	const rounds = 3 // one recovery is expected, and nobody else prepares in between
	for range rounds {
		resp, err := s.protocol.Begin(ctx)
		switch commitproto.KindOf(err) {
		case commitproto.KindIntentBlocked:
			return bootUserError(fmt.Errorf("%w; %s", err, s.abandonHint()))
		case commitproto.KindUnknownComponent:
			return bootUserError(err)
		}
		if err != nil {
			return err
		}
		if resp.AlreadyCommitted != nil {
			return bootError{errors.New(alreadyCommitted(resp.AlreadyCommitted)), codes.AlreadyExists}
		}
		if resp.Preview != (s.config.Preview != nil) {
			return fmt.Errorf("pipeline-api and the gateway configuration disagree whether run %s is a preview", s.config.GetRunID())
		}
		if resp.Recover == nil {
			s.begun = resp
			log.Printf("commit protocol: began component %q (epoch %d, %d checkpoints)", s.config.ComponentName, resp.Epoch, len(resp.Checkpoints))
			return nil
		}
		if err := s.recoverIntent(ctx, resp.Epoch, resp.Recover); err != nil {
			return err
		}
	}
	return fmt.Errorf("component %q has an unfinished commit again after %d were carried out", s.config.ComponentName, rounds)
}

func alreadyCommitted(rec *commitproto.CommitRecord) string {
	tables := make([]string, len(rec.Tables))
	for i, t := range rec.Tables {
		tables[i] = fmt.Sprintf("%s (%d rows)", t.Table, t.Rows)
	}
	return fmt.Sprintf("an earlier attempt of this run already committed this component (commit %s): %s", rec.IntentID, cmp.Or(strings.Join(tables, ", "), "no tables"))
}

// recoverIntent carries out p with nothing but p and this run's credentials.
// A table that has p's commit key is done; the others get their commit.
func (s *ServerV2) recoverIntent(ctx context.Context, epoch int64, p *commitproto.PreparedIntent) error {
	log.Printf("commit %s of run %s is not finished: carrying it out (%d tables)", p.IntentID, p.RunID, len(p.Intent.Tables))
	jobs, err := s.preparedJobs(p, p.RunID.String())
	if err != nil {
		return fmt.Errorf("commit %s of run %s: %w", p.IntentID, p.RunID, err)
	}
	results := s.runCommits(ctx, jobs)
	if err := s.resolve(ctx, epoch, p, jobs, results); err != nil {
		for _, r := range results {
			if r.Err != nil {
				err = fmt.Errorf("%w; table %s.%s: %w", err, r.Namespace, r.Table, r.Err)
			}
		}
		return err
	}
	log.Printf("commit %s of run %s is complete", p.IntentID, p.RunID)
	return nil
}

func (s *ServerV2) abandonHint() string {
	return fmt.Sprintf("an operator has to drop it with `datuplet pipeline state %s --component %s --abandon`", s.config.PipelineName, s.config.ComponentName)
}
