// Package datagateway provides the data gateway gRPC server.
//
// Path Handling Design:
// All storage paths flowing through DataGateway are treated as opaque URLs.
// Any parsing or normalization must happen in the data plane.
// Paths come from lakekeeper (per-table data prefix returned by
// LoadTable / CreateTable) and are passed verbatim to the DataPlane.
package datagateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	icebergtable "github.com/apache/iceberg-go/table"
	"github.com/datuplet/datuplet/pkg/icebergjob"
	"github.com/datuplet/datuplet/pkg/lib/secrets"
	"github.com/google/uuid"
	"google.golang.org/grpc"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/commitproto/memproto"
	"github.com/datuplet/datuplet/pkg/datagateway/format"
	"github.com/datuplet/datuplet/pkg/datagateway/jwks"
	dglakekeeper "github.com/datuplet/datuplet/pkg/datagateway/lakekeeper"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	runtokenpkg "github.com/datuplet/datuplet/pkg/datagateway/runtoken"
	"github.com/datuplet/datuplet/pkg/datagateway/schema"
	"github.com/datuplet/datuplet/pkg/datupleticeio"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// ServerV2 implements the DataGateway v2 gRPC service.
// It supports format conversion, transforms, and optimized Parquet output.
type ServerV2 struct {
	pb.UnimplementedDataGatewayServer

	config    *Config
	allocator memory.Allocator
	registry  *format.Registry

	// plane writes and reads table data. Built once by the DataPlaneFactory
	// in NewServerV2; nil only in hand-built test servers.
	plane DataPlane

	// rowCap enforces the preview row limit per output table; nil outside
	// preview runs.
	rowCap *rowCap

	writers map[string]*writerState
	// outputs are the physical tables writers were opened for, in the order
	// of their first writer. Commit makes one commit of each.
	outputs []*outputTable
	readers map[string]*readerState

	writerCounter int

	increments incrementPlanner

	mu sync.RWMutex

	// session is the state of the component's one write session. The write
	// calls are admitted, and Commit validates and closes the session, under
	// mu. commitFailure is why it failed; commitResult is what a repeated
	// Commit returns once it is committed.
	session       sessionState
	commitFailure string
	commitResult  *pb.CommitResponse

	// writes ends, with the reason as its cause, when no chunk can be written
	// any more: the Commit failed, the run was cancelled or the server closes.
	// It aborts the chunks in progress, also one that waits for its body.
	writes     context.Context
	stopWrites context.CancelCauseFunc

	// gRPC and HTTP servers (published under mu by BootGate.Ready; used by
	// Close for graceful stop).
	grpcServer *grpc.Server
	httpServer *http.Server
	httpAddr   string // HTTP server address (e.g., "localhost:50052")

	// runToken is the single per-run JWT projected by pipeline-api. The
	// lakekeeper resolver attaches it as `Authorization: Bearer …` on
	// every catalog/STS call; lakekeeper's FGA Check uses the synthetic
	// identity carried in `sub` to authz each operation.
	// Empty when the mount is absent (dev/Docker).
	runToken string

	// cancelCtx + cancelStop drive the in-band cancellation watcher.
	// On boot, ServerV2 starts a goroutine that polls
	// Config.PodAnnotationsPath; on `datuplet.io/cancel=true` it cancels
	// cancelCtx, which Server.Close listens for and initiates a graceful
	// shutdown. nil when no PodAnnotationsPath is configured.
	cancelCtx  context.Context
	cancelStop context.CancelFunc

	// grpcStopWait and httpStopWait are how long stopServers waits for the
	// requests in progress of each server.
	grpcStopWait, httpStopWait time.Duration

	// cancelled is set (under mu) by the cancel watcher before it snapshots
	// the open writers and readers; one published afterwards is aborted or
	// closed instead.
	cancelled bool

	// lakekeeperResolver is constructed at boot when Config.LakekeeperURL
	// is set. It owns the catalog-side LoadOrCreate plus the per-table
	// vended credentials.
	// nil when DG runs without lakekeeper (tests).
	lakekeeperResolver tableResolver

	// commitPool runs the per-table iceberg commits of the session Commit.
	// nil when lakekeeperResolver is nil: with Config.LocalDataDir (tests) Commit
	// then reports the written files as committed, else it fails.
	commitPool *CommitPool

	// protocol coordinates the session Commit with pipeline-api; begun is what
	// it answered at the start. attempt is in the names of the files this
	// process writes.
	protocol commitProtocol
	begun    *commitproto.BeginResponse
	attempt  string

	// state is the component's key-value state in this session, under mu.
	state componentState

	// auditProps are the snapshot summary entries from the run token: actor,
	// run-id, run-mode and pipeline-api. nil without one (tests).
	auditProps iceberg.Properties

	// compactFn runs one table compaction against the catalog (seam over
	// icebergjob.CompactTable). nil without a lakekeeper resolver.
	compactFn compactFunc

	// Maintenance seams (nil → Unimplemented), wired by the maintenance
	// tasks over the icebergjob functions.
	rewriteManifestsFn rewriteManifestsFunc
	expireFn           expireFunc
	orphansFn          orphansFunc

	// validatedClaims holds the validated run-token JWT claims set during
	// boot. Non-nil only when the run-token was successfully validated
	// against pipeline-api's JWKS. Used to wire lakekeeper routing
	// (warehouse + project_id) from the JWT payload rather than from
	// operator-supplied config fields.
	validatedClaims *runtokenpkg.ValidatedClaims

	recordSize recordSize
	// The limits of write.mode upsert, within the operator's ceilings; 0 (a
	// server not built by NewServerV2) is the default.
	upsertKeys     int64
	pendingDeletes int64
}

// String redacts the run token, which must not reach a log (RFC 019 §4.10).
func (s *ServerV2) String() string {
	return fmt.Sprintf("ServerV2{run_id=%q component=%q token=<redacted>}", s.config.RunID, s.config.ComponentName)
}

func (s *ServerV2) GoString() string { return s.String() }

// tableResolver is the catalog surface the server uses;
// *lakekeeper.Resolver implements it (an interface so tests can observe
// table creates).
type tableResolver interface {
	LoadOrCreateForWrite(ctx context.Context, ns, tbl string, sp dglakekeeper.SchemaProvider, layout dglakekeeper.Layout) (*dglakekeeper.WriterTarget, error)
	Catalog(ctx context.Context) (catalog.Catalog, error)
	Close() error
}

// sessionState is the state of the write session: open → committing →
// committed or failed, or open → failed when Commit finds a writer it must not
// commit. Only an open session takes OpenWriter, chunks and CloseWriter.
type sessionState int

const (
	sessionOpen sessionState = iota
	sessionCommitting
	sessionCommitted
	sessionFailed
)

// outputTable is a physical table and its writers.
type outputTable struct {
	bucket, table string
	mode          icebergjob.WriteMode
	writers       []*writerState
	key           []string // of an upsert
	strategy      string   // of an upsert
	keys          KeySet   // of an upsert, once a plane writer is opened; guarded by mu
	rebuilt       bool     // an append output that is replaced: see commitIncrements
}

// writerState holds the state for an active writer.
type writerState struct {
	writerID   string // Writer ID (e.g., "w1") - used in run-scoped file prefixes
	outputName string
	bucket     string         // Logical bucket (e.g., "raw") - used for logging/metadata only
	table      string         // Logical table (e.g., "orders") - used for logging/metadata only
	output     *iospec.Output // the entry that covers the table
	tableUUID  uuid.UUID      // set with basePath
	basePath   string         // Data prefix from lakekeeper (opaque, passed as-is to the plane); "" until the table exists
	creds      CredsSource
	// partSpec and tableSchema are the table's current partition spec and
	// schema once it exists (nil without a catalog: unpartitioned). layout is
	// the layout the files are written for, nil without a catalog. When the
	// commit changes the table's, partSpec is the spec the table will have.
	partSpec    *iceberg.PartitionSpec
	layout      *icebergjob.Layout
	clusterBy   []string // see WriterSpec.ClusterBy
	sortOrderID int
	tableSchema *iceberg.Schema
	// formatVersion is the table's format version once it exists (0 =
	// unknown).
	formatVersion int
	// variantCols are the columns declared variant (output columns, spec
	// C3c) and the table's variant columns when it existed at OpenWriter.
	// Read-only once the writer is published.
	variantCols map[string]bool
	// temporalCols are the columns declared date, timestamp or timestamptz.
	temporalCols map[string]schema.DataType
	// parseCols are the columns text input is parsed as strings for (see
	// textTemporalColumns); parseSchema is the component's schema with them
	// so typed, nil when the schema is inferred or the format is not text.
	parseCols   map[string]schema.DataType
	parseSchema *schema.Schema

	// Input format for Content-Type validation
	inputFormat format.DataFormat

	// Format adapter for parsing input
	adapter format.FormatAdapter

	// schema is the input schema records are parsed with:
	// component-supplied, or inferred from the first chunk and then set
	// under s.mu.
	schema *schema.Schema
	// outputSchema is the destination schema: schema with its variant
	// columns (spec C4) in the canonical layout. It is the table schema, the
	// plane writer's schema, and what every normalized record must match.
	outputSchema   *schema.Schema
	schemaInferred bool

	// initMu serializes the first-chunk path (deferred create + plane
	// writer open) and the writer Close, so two parallel chunk requests for
	// the same writerID cannot open two plane writers.
	initMu sync.Mutex

	// inferring holds an element while a chunk is processed whose schema is
	// inferred: the later chunks are parsed with the schema it publishes. A
	// channel, so that waiting for it ends with the request; never held while
	// a body is read. Taken before initMu.
	inferring chan struct{}
	// reading holds an element while the one chunk that may be buffered before
	// the schema is known is read and processed. Taken before inferring; the
	// chunks waiting for it go on when opened is closed, with tw set.
	reading, opened chan struct{}

	// tw is the plane writer, opened on the first chunk. Set under initMu
	// and s.mu.
	tw TableWriter

	// pendingWrites counts the chunks being processed. closing is set when a
	// close starts and refuses later chunks. closed is set, with the Parquet
	// files tw produced, when the close succeeded. err is the first failed or
	// refused chunk, or the failed close: the writer lost rows and can no
	// longer be closed. All under s.mu.
	pendingWrites   int
	closing, closed bool
	files           []WrittenFile
	err             error
}

// schemaID is the id of the table's schema the writer writes for, 0 without a
// catalog.
func (ws *writerState) schemaID() int {
	if ws.tableSchema == nil {
		return 0
	}
	return ws.tableSchema.ID
}

// joinStoragePath joins a base path with a filename in a URL-safe way.
// It handles both URL schemes (s3://, file://) and plain relative paths.
// This avoids creating double slashes when basePath has a trailing slash.
func joinStoragePath(basePath, filename string) string {
	// Ensure basePath ends with exactly one /
	basePath = strings.TrimSuffix(basePath, "/") + "/"
	return basePath + filename
}

// NewServerV2 creates a new v2 gateway server: it resolves secret refs,
// validates the run token, builds the lakekeeper resolver and commit pool,
// calls newPlane exactly once, begins the component's attempt at pipeline-api
// and only then starts the cancel watcher.
// Boot failures are returned (the binary exits with an application code).
func NewServerV2(cfg *Config, newPlane DataPlaneFactory) (*ServerV2, error) {
	if newPlane == nil {
		return nil, errors.New("data gateway: no data plane factory")
	}
	// Resolve $[name] references in the component config. Fail fast — if any
	// reference can't be resolved, the gateway refuses to start and the Pod
	// surfaces the error via its status.
	if len(cfg.ComponentCfg) > 0 {
		if err := resolveSecretRefsInConfig(cfg); err != nil {
			return nil, fmt.Errorf("secret resolution failed: %w", err)
		}
	}

	// A local data dir would bypass the per-table vended-creds contract
	// that lakekeeper routing requires.
	if cfg.LakekeeperURL != "" && cfg.LocalDataDir != "" {
		return nil, errors.New("data gateway: a local data dir must not be set when LakekeeperURL is configured")
	}

	for i := range cfg.Inputs {
		if _, err := readWindow(&cfg.Inputs[i], cfg.RunTime); err != nil {
			return nil, fmt.Errorf("data gateway: input %s: %w", cfg.Inputs[i].Table, err)
		}
	}

	upsertKeys, pendingDeletes, err := upsertLimits(cfg)
	if err != nil {
		return nil, fmt.Errorf("data gateway: %w", err)
	}

	httpAddr := cfg.HTTPListenAddr()
	// Validate the mounted run-token JWT against pipeline-api's JWKS.
	// Soft-degrade preserved for tests without a mounted token — caller
	// checks path emptiness before invoking the validator.
	//
	// In production both RunTokenPath and PipelineAPIJWKSURL are set by the
	// operator. If RunTokenPath is set but JWKS URL is not (misconfiguration),
	// fail-closed at boot to prevent running without JWT validation.
	var runToken string
	var validatedClaims *runtokenpkg.ValidatedClaims
	if cfg.RunTokenPath != "" {
		if cfg.PipelineAPIJWKSURL == "" {
			return nil, errors.New("data gateway: RunTokenPath is set but PipelineAPIJWKSURL is empty — refusing to boot without JWT validation")
		}
		var err error
		validatedClaims, runToken, err = validateRunTokenForBoot(cfg)
		if err != nil {
			return nil, fmt.Errorf("data gateway: run-token validation failed: %w", err)
		}
		// pipeline-api would take commits as made that no catalog has.
		if cfg.LakekeeperURL == "" {
			return nil, errors.New("data gateway: RunTokenPath is set but LakekeeperURL is empty — refusing to boot without a catalog to commit to")
		}
		log.Printf("data gateway: run-token validated; routing to warehouse=%q project_id=%q", validatedClaims.Warehouse, validatedClaims.ProjectID)
	}
	s := &ServerV2{
		grpcStopWait:    10 * time.Second,
		httpStopWait:    5 * time.Second,
		config:          cfg,
		allocator:       memory.NewGoAllocator(),
		registry:        format.DefaultRegistry(),
		writers:         make(map[string]*writerState),
		readers:         make(map[string]*readerState),
		httpAddr:        httpAddr,
		runToken:        runToken,
		validatedClaims: validatedClaims,
		attempt:         uuid.NewString()[:8],
		upsertKeys:      upsertKeys,
		pendingDeletes:  pendingDeletes,
	}
	if validatedClaims != nil {
		s.protocol = newProtocolClient(cfg.PipelineAPIJWKSURL, runToken, cfg.GetRunID(), cfg.ComponentName)
	} else {
		// No pipeline-api, and no catalog either (tests).
		s.protocol = memproto.New().Session(cfg.GetRunID(), cfg.ComponentName, cfg.Preview != nil)
	}
	s.writes, s.stopWrites = context.WithCancelCause(context.Background())
	if cfg.Preview != nil && cfg.Preview.RowLimit > 0 {
		s.rowCap = newRowCap(cfg.Preview.RowLimit)
	}

	// When LakekeeperURL is configured, construct the catalog resolver.
	// DG's per-write path then asks lakekeeper for vended STS creds + a
	// per-table data prefix. When unset (tests), the field stays nil and
	// writes go to LocalDataDir. Warehouse + project_id come from the
	// validated JWT claims.
	if cfg.LakekeeperURL != "" {
		if s.validatedClaims == nil {
			return nil, errors.New("data gateway: LakekeeperURL is set but no validated run-token claims — refusing to boot")
		}
		res, lkErr := dglakekeeper.NewResolver(cfg.LakekeeperURL, s.validatedClaims.Warehouse, runToken, s.validatedClaims.ProjectID)
		if lkErr != nil {
			return nil, fmt.Errorf("lakekeeper resolver: %w", lkErr)
		}
		s.lakekeeperResolver = res

		// Computed once: the token is fixed for the gateway's lifetime.
		auditProps := icebergjob.BuildSnapshotSummary(runToken, cfg.GetRunID())
		s.auditProps = auditProps

		s.commitPool = NewCommitPool(CommitPoolConfig{
			Timeout:   commitTimeoutFromEnv(),
			CatalogFn: res.Catalog,
			CommitFn: func(ctx context.Context, cat catalog.Catalog, j CommitJob) (*icebergjob.CommitResult, error) {
				opts := []icebergjob.CommitOption{icebergjob.WithSchemaID(j.SchemaID)}
				if j.Before != nil {
					opts = append(opts, icebergjob.BeforeCommit(j.Before))
				}
				if j.Strategy == iospec.StrategyCopyOnWrite {
					opts = append(opts, icebergjob.WithRewriter(s.plane.OpenRewriter(j.Namespace, j.Table)))
				}
				return icebergjob.CommitTableFiles(ctx, icebergjob.PinTable(cat, j.TableUUID), icebergtable.Identifier{j.Namespace, j.Table},
					j.DataPaths, j.Partition, j.Mode, j.Props, j.Key, opts...)
			},
		})

		s.compactFn = func(ctx context.Context, ident icebergtable.Identifier, opts icebergjob.CompactOpts, key string) (*icebergjob.CompactResult, error) {
			cat, err := res.Catalog(ctx)
			if err != nil {
				return nil, fmt.Errorf("catalog: %w", err)
			}
			return icebergjob.CompactTable(ctx, cat, ident, opts, auditProps, key)
		}

		s.rewriteManifestsFn = func(ctx context.Context, ident icebergtable.Identifier, opts icebergjob.RewriteManifestsOpts) (*icebergjob.RewriteManifestsResult, error) {
			cat, err := res.Catalog(ctx)
			if err != nil {
				return nil, fmt.Errorf("catalog: %w", err)
			}
			return icebergjob.RewriteTableManifests(ctx, cat, ident, opts)
		}

		s.expireFn = func(ctx context.Context, ident icebergtable.Identifier, opts icebergjob.ExpireOpts) (*icebergjob.ExpireResult, error) {
			cat, err := res.Catalog(ctx)
			if err != nil {
				return nil, fmt.Errorf("catalog: %w", err)
			}
			return icebergjob.ExpireTableSnapshots(ctx, cat, ident, opts)
		}

		s.orphansFn = func(ctx context.Context, ident icebergtable.Identifier, opts icebergjob.OrphanOpts) (*icebergjob.OrphanResult, error) {
			cat, err := res.Catalog(ctx)
			if err != nil {
				return nil, fmt.Errorf("catalog: %w", err)
			}
			return icebergjob.DeleteTableOrphanFiles(ctx, cat, ident, opts)
		}

		// Wire the per-gateway run-token into datupleticeio's
		// loadTable-refresh path so iceberg-go's `gs://` IO factory
		// can re-fetch fresh GCS vended creds when the initial token
		// nears expiry (or arrives already-stale from lakekeeper's
		// own credential cache). Without this hook the refresh path
		// errors out and reads against multi-table inputs fail with
		// HTTP 401 the moment the first token TTL elapses.
		runTokenCapture := runToken
		datupleticeio.SetTokenProvider(func(context.Context) (string, error) {
			return runTokenCapture, nil
		})
	}

	// The plane is built after token validation (a reader's catalog ATTACH
	// needs the validated claims), before the session begins, which can carry out
	// a commit that rewrites files, and published BEFORE the cancel watcher
	// starts, so a cancel annotation already present at boot interrupts it.
	boot := BootInfo{RunID: cfg.GetRunID(), LakekeeperURL: cfg.LakekeeperURL, Token: runToken}
	if validatedClaims != nil {
		boot.ProjectID = validatedClaims.ProjectID
		boot.Warehouse = validatedClaims.Warehouse
	}
	plane, err := newPlane(context.Background(), boot)
	if err == nil && plane == nil {
		err = errors.New("factory returned no data plane")
	}
	if err != nil {
		if s.commitPool != nil {
			s.commitPool.Cancel()
		}
		return nil, fmt.Errorf("data gateway: data plane: %w", err)
	}
	s.plane = plane

	if err := s.beginSession(); err != nil {
		if s.commitPool != nil {
			s.commitPool.Cancel()
		}
		_ = plane.Close()
		return nil, fmt.Errorf("data gateway: %w", err)
	}

	// Kick off the in-band cancel watcher. WatchCancelAnnotation only
	// waits for ctx when PodAnnotationsPath is empty (non-K8s).
	cancelCtx, cancelStop := context.WithCancel(context.Background())
	s.cancelCtx = cancelCtx
	s.cancelStop = cancelStop
	go s.watchCancel(cancelCtx, cancelStop)

	return s, nil
}

// errRunCancelled fails writes that would open a plane writer after the cancel
// annotation was observed.
var errRunCancelled = errors.New("data gateway: run cancelled")

// errClosing fails the chunks in progress when the server closes.
var errClosing = errors.New("data gateway: shutting down")

func (s *ServerV2) isCancelled() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cancelled
}

// watchCancel waits for the cancel annotation; on it, it cancels the commit
// pool, interrupts the data plane, aborts every open writer, closes every
// open reader and cancels ctx (Serve watches it and stops the servers).
func (s *ServerV2) watchCancel(ctx context.Context, stop context.CancelFunc) {
	if err := WatchCancelAnnotation(ctx, s.config.PodAnnotationsPath, s.config.CancelPollInterval); err != nil {
		return // ctx done: server closing
	}
	log.Printf("datuplet.io/cancel=true observed on pod annotations; initiating graceful shutdown")
	if s.commitPool != nil {
		log.Printf("cancel: cancelling commit pool")
		s.commitPool.Cancel()
	}
	s.mu.Lock()
	s.cancelled = true
	s.stopWrites(errRunCancelled)
	open := s.unfinishedWriters()
	readers := s.openReadersLocked()
	s.mu.Unlock()
	s.plane.Interrupt()
	abortWriters(open)
	for _, rs := range readers {
		rs.close()
	}
	stop()
}

// unfinishedWriters returns the plane writers that were not closed; the caller
// holds s.mu, and aborts them after releasing it.
func (s *ServerV2) unfinishedWriters() []TableWriter {
	var out []TableWriter
	for _, ws := range s.writers {
		if ws.tw != nil && !ws.closed {
			out = append(out, ws.tw)
		}
	}
	return out
}

// abortWriters aborts writers concurrently, as each may wait for the abort of
// its upload, and returns when all have ended.
func abortWriters(writers []TableWriter) {
	var wg sync.WaitGroup
	for _, tw := range writers {
		wg.Go(tw.Abort)
	}
	wg.Wait()
}

// openReadersLocked returns the open readers; the caller holds s.mu.
func (s *ServerV2) openReadersLocked() []*readerState {
	out := make([]*readerState, 0, len(s.readers))
	for _, rs := range s.readers {
		out = append(out, rs)
	}
	return out
}

// validateRunTokenForBoot performs the JWT validation + raw-token read for DG
// startup. It is extracted from NewServerV2 so tests can call it directly
// and assert on the returned error without triggering log.Fatalf.
//
// Returns (validatedClaims, rawJWT, error). rawJWT is the trimmed JWT string
// needed for outbound Bearer on catalog/STS calls. Both are empty/nil on error.
func validateRunTokenForBoot(cfg *Config) (*runtokenpkg.ValidatedClaims, string, error) {
	jwksClient := jwks.NewClient(cfg.PipelineAPIJWKSURL, nil)
	expectedRunID := os.Getenv("RUN_ID")
	if expectedRunID == "" {
		return nil, "", fmt.Errorf("RUN_ID env not set — required for run-token validation (Secret-swap defence)")
	}
	claims, err := runtokenpkg.LoadAndValidateRunToken(context.Background(), cfg.RunTokenPath, jwksClient, expectedRunID)
	if err != nil {
		return nil, "", err
	}
	b, readErr := readBoundedFile(cfg.RunTokenPath)
	if readErr != nil {
		return nil, "", fmt.Errorf("re-read run-token for Bearer: %w", readErr)
	}
	return claims, strings.TrimSpace(string(b)), nil
}

// resolveSecretRefsInConfig decodes ComponentCfg as JSON, walks the tree via
// pkg/lib/secrets.Resolve using a FileProvider rooted at cfg.SecretsDir, and
// re-encodes. No-op if the tree contains no $[name] refs.
func resolveSecretRefsInConfig(cfg *Config) error {
	var tree any
	if err := json.Unmarshal(cfg.ComponentCfg, &tree); err != nil {
		return fmt.Errorf("ComponentCfg is not valid JSON: %w", err)
	}

	// Validate first to detect refs without file I/O (and surface syntax errors
	// with the same wording the pipeline parser uses).
	refs, err := secrets.Validate(tree)
	if err != nil {
		return err
	}
	if len(refs) == 0 {
		return nil
	}
	if cfg.SecretsDir == "" {
		return fmt.Errorf("ComponentCfg references %d secret(s) %v but SecretsDir is empty", len(refs), refs)
	}

	provider := secrets.NewFileProvider(cfg.SecretsDir)
	resolved, names, resolveErr := secrets.Resolve(tree, provider)
	if resolveErr != nil {
		return resolveErr
	}

	out, err := json.Marshal(resolved)
	if err != nil {
		return fmt.Errorf("re-marshal resolved config: %w", err)
	}
	cfg.ComponentCfg = out
	log.Printf("resolved secret refs: %v", names)
	return nil
}

// stopServersOnCancel reacts to in-band cancellation: when the cancel
// watcher fires, the cancelCtx becomes Done and we stop the gRPC server
// AND shut down the HTTP data plane, so a cancel that arrives
// while serving still causes a clean exit without requiring the orchestrator
// to call Close explicitly.
//
// Shutting down the HTTP listener after the gRPC stop is load-bearing for the
// cancel-via-annotation contract: otherwise an in-flight `/data/write/...`
// upload could keep streaming bytes for the ≤15-min STS leak window even
// though the run has been cancelled.
func (s *ServerV2) stopServersOnCancel(grpcServer *grpc.Server) {
	if s.cancelCtx == nil {
		return
	}
	go func() {
		<-s.cancelCtx.Done()
		log.Printf("data gateway: cancel context fired; stopping gRPC server")
		s.mu.RLock()
		httpServer := s.httpServer
		s.mu.RUnlock()
		s.stopServers(grpcServer, httpServer)
	}()
}

// stopServers stops the servers that are not nil, gRPC first. A client that
// stopped receiving would keep a graceful stop waiting for ever, so each is
// forced after its wait: the connections are closed, which ends their handlers.
func (s *ServerV2) stopServers(grpcServer *grpc.Server, httpServer *http.Server) {
	if grpcServer != nil {
		stopGRPC(grpcServer, s.grpcStopWait)
	}
	if httpServer != nil {
		ctx, cancel := context.WithTimeout(context.Background(), s.httpStopWait)
		defer cancel()
		if err := httpServer.Shutdown(ctx); err != nil {
			log.Printf("Warning: HTTP server shutdown: %v; closing its connections", err)
			_ = httpServer.Close()
		}
	}
}

// ServeWithHTTP binds the HTTP data plane (Config.HTTPAddr) and gRPC
// (grpcAddr) listeners, then serves both; it returns after a graceful stop
// (Close, or the cancel annotation). A bind failure is returned. The
// gateway binary instead binds before boot and serves through a BootGate.
func (s *ServerV2) ServeWithHTTP(grpcAddr string) error {
	httpLis, err := net.Listen("tcp", s.httpAddr)
	if err != nil {
		return fmt.Errorf("failed to listen on %s (HTTP): %w", s.httpAddr, err)
	}
	grpcLis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		httpLis.Close()
		return fmt.Errorf("failed to listen on %s: %w", grpcAddr, err)
	}
	gate := NewBootGate()
	gate.Ready(s)
	go func() {
		if err := gate.ServeDataHTTP(httpLis); err != nil {
			log.Printf("HTTP server error: %v", err)
		}
	}()
	return gate.ServeGRPC(grpcLis)
}

// httpHandler is the HTTP data plane's request router.
func (s *ServerV2) httpHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/data/write/", s.handleWrite)
	mux.HandleFunc("/data/read/", s.handleRead)
	mux.HandleFunc("/health", s.handleHealth)
	return mux
}

// handleHealth handles HTTP health check requests.
func (s *ServerV2) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

// ============================================================================
// Lifecycle RPCs
// ============================================================================

func (s *ServerV2) GetConfig(ctx context.Context, req *pb.GetConfigRequest) (*pb.ComponentConfig, error) {
	var inputBuckets, outputBuckets []string
	addBucket := func(list []string, bucket string) []string {
		if slices.Contains(list, bucket) {
			return list
		}
		return append(list, bucket)
	}

	inputTables := make([]*pb.InputTableConfig, 0, len(s.config.Inputs))
	for i := range s.config.Inputs {
		in := &s.config.Inputs[i]
		bucket, table := in.BucketAndTable()
		inputBuckets = addBucket(inputBuckets, bucket)
		if !in.IsBucket() {
			inputTables = append(inputTables, &pb.InputTableConfig{Bucket: bucket, Table: table, Alias: in.Alias})
		}
	}

	outputConfig := &pb.OutputConfig{DefaultBucket: s.config.defaultBucket()}
	for i := range s.config.Outputs {
		out := &s.config.Outputs[i]
		bucket, table := out.BucketAndTable()
		outputBuckets = addBucket(outputBuckets, bucket)
		if out.IsBucket() {
			outputConfig.Buckets = append(outputConfig.Buckets, &pb.BucketOutputConfig{Name: bucket, WriteMode: out.WriteMode()})
			continue
		}
		var columns []*pb.ColumnConfig
		for _, c := range out.Columns {
			typ := c.Type
			if typ == schema.TypeVariant.String() {
				typ = schema.TypeString.String()
			}
			columns = append(columns, &pb.ColumnConfig{
				Name: c.Name,
				Type: typ,
			})
		}
		outputConfig.Tables = append(outputConfig.Tables, &pb.TableOutputConfig{
			Name:      table,
			Bucket:    bucket,
			WriteMode: out.WriteMode(),
			Alias:     out.Alias,
			Columns:   columns,
		})
	}

	// StorageBootstrap (direct storage access for native components) is no
	// longer built: all component data flows through the gateway.
	var previewRowLimit int64
	if s.config.Preview != nil {
		previewRowLimit = s.config.Preview.RowLimit
	}
	return &pb.ComponentConfig{
		DefaultedModeOutputs: s.config.defaultedModeOutputs(),

		PreviewRowLimit: previewRowLimit,
		ExecutionId:     s.config.RunID,
		ComponentName:   s.config.ComponentName,
		InputBuckets:    inputBuckets,
		OutputBuckets:   outputBuckets,
		InputTables:     inputTables,
		OutputConfig:    outputConfig,
		Config:          s.config.ComponentCfg,
		ChunkSize:       s.config.ChunkSize,
	}, nil
}

// Shutdown is a no-op RPC retained for protocol compatibility.
// Actual server teardown is driven by the process lifecycle (ctx cancel /
// signal) via Close, not by this RPC.
func (s *ServerV2) Shutdown(ctx context.Context, req *pb.ShutdownRequest) (*pb.ShutdownResponse, error) {
	return &pb.ShutdownResponse{}, nil
}

// Close cleans up server resources.
// Safe to call concurrently with Serve; gracefully stops the gRPC server
// and shuts down the HTTP data plane within a bounded timeout.
func (s *ServerV2) Close() error {
	// Stop the in-band cancel watcher goroutine.
	if s.cancelStop != nil {
		s.cancelStop()
	}
	// Nothing is committed any more, so no chunk is worth waiting for.
	if s.stopWrites != nil {
		s.stopWrites(errClosing)
	}

	s.mu.RLock()
	grpcServer, httpServer := s.grpcServer, s.httpServer
	s.mu.RUnlock()
	s.stopServers(grpcServer, httpServer)

	// Commits in flight end before the catalog connection goes away.
	if s.commitPool != nil {
		s.commitPool.Cancel()
		s.commitPool.Drain()
	}

	// Close the data plane once no commit can still be running; open
	// writers and readers end with it.
	s.mu.Lock()
	readers := s.openReadersLocked()
	s.mu.Unlock()
	for _, rs := range readers {
		rs.close()
	}
	if s.plane != nil {
		if err := s.plane.Close(); err != nil {
			log.Printf("Warning: data plane close error: %v", err)
		}
	}

	// Release the lakekeeper resolver's resources. For SQLite-filesystem
	// mode this closes the underlying *sql.DB pool that the lazy-init
	// shim opened; for REST mode it's a no-op.
	if s.lakekeeperResolver != nil {
		if err := s.lakekeeperResolver.Close(); err != nil {
			log.Printf("Warning: lakekeeper resolver close error: %v", err)
		}
	}

	return nil
}

// ============================================================================
// Logging RPC
// ============================================================================

func (s *ServerV2) Log(ctx context.Context, req *pb.LogRequest) (*pb.LogResponse, error) {
	fields := ""
	if len(req.Fields) > 0 {
		for k, v := range req.Fields {
			fields += fmt.Sprintf(" %s=%s", k, v)
		}
	}

	log.Printf("[%s] [%s] %s%s", s.config.ComponentName, req.Level, req.Message, fields)

	return &pb.LogResponse{}, nil
}

// ============================================================================
// Helper Functions
// ============================================================================

// protoToDataFormat converts proto DataFormat to format.DataFormat.
func protoToDataFormat(f pb.DataFormat) format.DataFormat {
	switch f {
	case pb.DataFormat_FORMAT_CSV:
		return format.FormatCSV
	case pb.DataFormat_FORMAT_JSON:
		return format.FormatJSON
	case pb.DataFormat_FORMAT_JSONL:
		return format.FormatJSONL
	case pb.DataFormat_FORMAT_PARQUET:
		return format.FormatParquet
	case pb.DataFormat_FORMAT_ARROW_IPC:
		return format.FormatArrowIPC
	default:
		return format.FormatUnknown
	}
}

// dataFormatToProto converts format.DataFormat to proto DataFormat.
func dataFormatToProto(f format.DataFormat) pb.DataFormat {
	switch f {
	case format.FormatCSV:
		return pb.DataFormat_FORMAT_CSV
	case format.FormatJSON:
		return pb.DataFormat_FORMAT_JSON
	case format.FormatJSONL:
		return pb.DataFormat_FORMAT_JSONL
	case format.FormatParquet:
		return pb.DataFormat_FORMAT_PARQUET
	case format.FormatArrowIPC:
		return pb.DataFormat_FORMAT_ARROW_IPC
	default:
		return pb.DataFormat_FORMAT_UNSPECIFIED
	}
}

// protoToSchema converts proto Schema to schema.Schema.
func protoToSchema(pbSchema *pb.Schema) (*schema.Schema, error) {
	if pbSchema == nil {
		return nil, nil
	}

	columns := make([]schema.ColumnDef, len(pbSchema.Columns))
	for i, col := range pbSchema.Columns {
		columns[i] = schema.ColumnDef{
			Name:     col.Name,
			Type:     schema.ParseDataType(col.Type),
			Nullable: col.Nullable,
			FieldID:  col.FieldId, // Preserve Iceberg field ID from proto
		}
	}

	return schema.NewSchema(columns)
}

// schemaToProto converts schema.Schema to proto Schema.
func schemaToProto(s *schema.Schema) *pb.Schema {
	if s == nil {
		return nil
	}

	columns := make([]*pb.ColumnDef, s.NumColumns())
	for i := 0; i < s.NumColumns(); i++ {
		col := s.Column(i)
		fieldID := col.FieldID
		// Auto-assign field IDs if not set (starting from 1)
		if fieldID == 0 {
			fieldID = int32(i + 1)
		}
		columns[i] = &pb.ColumnDef{
			Name:     col.Name,
			Type:     col.Type.String(),
			Nullable: col.Nullable,
			FieldId:  fieldID, // Include Iceberg field ID
		}
	}

	return &pb.Schema{Columns: columns}
}
