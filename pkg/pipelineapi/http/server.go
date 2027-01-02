package http

import (
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/datuplet/datuplet/pkg/pipeline/validate"
	"github.com/datuplet/datuplet/pkg/pipelineapi/apps"
	"github.com/datuplet/datuplet/pkg/pipelineapi/auth"
	"github.com/datuplet/datuplet/pkg/pipelineapi/authz"
	"github.com/datuplet/datuplet/pkg/pipelineapi/preview"
	"github.com/datuplet/datuplet/pkg/pipelineapi/projectgate"
	"github.com/datuplet/datuplet/pkg/pipelineapi/queryproxy"
	"github.com/datuplet/datuplet/pkg/pipelineapi/runbackend"
	"github.com/datuplet/datuplet/pkg/pipelineapi/storage"
	"github.com/datuplet/datuplet/pkg/pipelineapi/tokens"
)

// Server is the HTTP surface of pipeline-api.
type Server struct {
	db           *pgxpool.Pool
	signer       *tokens.Signer
	cookieSecure bool
	k8s          client.Client
	publicURL    string // base URL advertised in OIDC discovery; e.g. "http://pipeline-api.datuplet.svc.cluster.local:8081"
	staticDir    string // ui/product/ directory; empty disables /ui/*
	backend      runbackend.Backend
	resolver     auth.UserResolver
	authzr       authz.Authorizer
	// authzReady is closed once authzr works; nil means there is nothing to
	// wait for. See requireAuthz.
	authzReady <-chan struct{}
	projects   ProjectReader
	pipelines  PipelineStore
	// commitProbe may be nil: abandoned tables are then reported as unknown.
	commitProbe CommitProbe
	runs        RunReader
	storage     *storage.Service
	// projectGate is the shared project-authz + warehouse prologue (RFC 025
	// §4.6 amendment) consumed by the storage handlers' resolveProject /
	// resolveWarehouse — the same instance the query proxy uses. Wired via
	// WithProjectGate from the lakekeeper wiring block in main.go. nil is
	// safe: resolveProject soft-degrades to 503 instead of nil-derefing.
	projectGate *projectgate.Gate
	// cliToken: deploy-time public URL + warehouse name returned in the
	// `POST /api/v1/auth/token` response body so the CLI can talk to
	// lakekeeper directly. Empty = endpoint stays
	// registered but emits "" — the CLI then falls back to its own
	// configured value.
	cliLakekeeperURL string
	cliWarehouseName string
	// cliTokenLimiter rate-limits POST /api/v1/auth/token by client IP.
	// Initialised in NewServer; never nil.
	cliTokenLimiter *auth.Limiter
	// queryHandler is a pre-built http.Handler for
	// POST /api/v1/projects/{pid}/query, constructed in main.go at config
	// time (same pattern as storage.NewForLakekeeper).
	// Nil when the query service is not configured; the route stays unregistered.
	queryHandler http.Handler
	// queryCore is the same *queryproxy.Core queryHandler wraps (Task 3.1).
	// The storage-preview handler drives it directly via Core.Preview,
	// bypassing the HTTP request/response plumbing. nil when the query
	// service is not configured — the storage block guards on it before
	// setting HTTPHandlers.Query, to avoid a typed-nil PreviewRunner.
	queryCore *queryproxy.Core
	// localQueryMintHandler is the pre-built http.Handler for
	// POST /api/v1/query/token (RFC 022 §5.3) — the per-invocation query-JWT
	// mint endpoint the laptop-side `datuplet-query` CLI calls. Built in
	// main.go whenever the signer exists (so the policy-off 403 path works
	// even when client-side query is disabled). Nil → route unregistered.
	localQueryMintHandler http.Handler
	// secretsK8s is the K8s client the project-secrets handlers use to
	// lazily ensure the managed Secret and apply merge-PATCHes. Wired via
	// WithSecrets; when nil, the secrets routes are left unregistered.
	secretsK8s client.Client
	// secretsClock supplies "now" for the "datuplet.io/updated-<key>"
	// annotation. Injected (not read inside the patch helper) so tests get
	// deterministic timestamps.
	secretsClock func() time.Time
	// registry is pipeline-api's view of the component registry: Resolve is
	// threaded into ValidatePipeline on the pipeline save path (replacing
	// R5's temporary nil), and List backs the /api/v1/components catalog
	// handlers. When nil, both the catalog routes stay unregistered AND
	// handlePutPipeline validates with a nil RegistryView (registry
	// resolution + config-schema checks skipped) — same soft-degrade shape
	// as the other With* seams.
	registry ComponentRegistry
	// serverAdmin answers "is this user a platform superadmin?" for the
	// mustBeSuperadmin guard and the is_superadmin flag on GET
	// /api/v1/auth/me. Wired via WithServerAdmin; nil (authz disabled) →
	// the guard returns 503 and is_superadmin degrades to false.
	serverAdmin authz.ServerAdminChecker
	// componentAdmin is the write seam behind the superadmin-gated
	// PUT/DELETE /api/v1/admin/components/{name} routes. Wired via
	// WithComponentAdmin over the ComponentDefinition K8s client; nil leaves
	// those routes unregistered.
	componentAdmin ComponentRegistryWriter
	// policy carries the chart-configured pipeline-policy bounds (RFC 026
	// §4.6) enforced on the PUT diff-gate for non-superadmins. Wired via
	// WithPipelinePolicy from PIPELINE_POLICY_* env in main.go; nil disables
	// all bound checks (ValidateTyped treats a nil *Policy as "no policy").
	policy *validate.Policy
	// limits are the ceilings of the installation's gateways, checked for every
	// user on save, validate and preview. Wired via WithGatewayLimits; nil
	// disables the check.
	limits *validate.Limits
	// appsStore / appsIdentity back the user-apps routes (RFC 028). Wired via
	// WithApps; when either is nil the app routes stay unregistered — same
	// soft-degrade gate as the other With* seams.
	appsStore    *apps.Store
	appsIdentity apps.IdentityManager
	// appsInternalToken is the shared service credential gating the
	// worker-facing /internal/v1/* routes (RFC 028 §5.2). Wired via
	// WithAppsInternal from DATUPLET_APPS_INTERNAL_TOKEN_FILE; nil leaves the
	// whole internal block unregistered, so app-worker gets a clear 404
	// rather than an unauthenticated surface.
	appsInternalToken *apps.ServiceToken
	// previews backs the /api/v1/projects/{pid}/previews routes. Wired via
	// WithPreviews; nil leaves those routes unregistered.
	previews previewService
}

// NewServer constructs a Server bound to the given DB pool. db may be nil
// for tests that don't exercise the data plane.
func NewServer(db *pgxpool.Pool) *Server {
	return &Server{
		db: db,
		// 10 requests / minute / IP on POST /api/v1/auth/token.
		// The limit is intentionally tight: argon2id verification dominates
		// the latency budget on the success path, so we want to stop a
		// brute-force attempt before it consumes CPU. 10/min/IP is a
		// comfortable ceiling for legitimate operator behavior (login from
		// a single laptop, occasional re-login when the JWT TTL elapses).
		cliTokenLimiter: auth.NewLimiter(10, time.Minute),
	}
}

// WithCookieSecure toggles the Secure flag on the session cookie.
// Production deployments behind TLS should set this true.
func (s *Server) WithCookieSecure(secure bool) *Server {
	s.cookieSecure = secure
	return s
}

// WithSigner attaches a signing key for JWT minting and JWKS publishing.
// When absent, /api/v1/auth/jwks.json returns 404 and token-minting handlers
// (Plan C2b) refuse to start.
func (s *Server) WithSigner(signer *tokens.Signer) *Server {
	s.signer = signer
	return s
}

// WithK8sClient attaches the Kubernetes client used by run-trigger.
func (s *Server) WithK8sClient(c client.Client) *Server {
	s.k8s = c
	return s
}

// WithPublicURL sets the base URL advertised in the OIDC discovery doc
// served at /.well-known/openid-configuration. Lakekeeper fetches that doc
// to discover jwks_uri + issuer; the URL must be reachable from
// lakekeeper's network position. Examples:
//
//	cluster: "http://pipeline-api.datuplet.svc.cluster.local:8081"
//	local mode (lakekeeper in compose, pipeline-api on host): "http://host.docker.internal:8081"
//
// When empty (or no signer), /.well-known/openid-configuration returns 404
// — useful for tests that don't need OIDC.
func (s *Server) WithPublicURL(url string) *Server {
	s.publicURL = url
	return s
}

// WithRunBackend wires the run-trigger/cancel backend. Register as the
// last step in the builder chain — the presence of a backend gates
// registration of the trigger + cancel routes.
func (s *Server) WithRunBackend(b runbackend.Backend) *Server {
	s.backend = b
	return s
}

// WithUserResolver wires the UserResolver used by WithUser middleware to
// resolve incoming requests to a *store.User. When nil, all authenticated
// routes are left unregistered (they would nil-deref otherwise).
func (s *Server) WithUserResolver(r auth.UserResolver) *Server {
	s.resolver = r
	return s
}

// WithAuthorizer wires the OpenFGA-backed Authorizer used by
// project-scoped handlers. When nil, project /
// pipeline / run handlers are left unregistered — same gate shape as
// the resolver/store wiring above.
func (s *Server) WithAuthorizer(a authz.Authorizer) *Server {
	s.authzr = a
	return s
}

// WithAuthzReady makes every authorization-dependent route answer 503 until
// ready is closed. A nil ready (authorization disabled) does not guard.
func (s *Server) WithAuthzReady(ready <-chan struct{}) *Server {
	s.authzReady = ready
	return s
}

// WithProjectReader wires the /api/v1/projects handlers. Cluster mode
// passes NewPgxProjectReader(pool); local mode passes
// NewLocalProjectReader(). When nil, the project endpoints are left
// unregistered (they would nil-deref otherwise).
func (s *Server) WithProjectReader(p ProjectReader) *Server {
	s.projects = p
	return s
}

// WithPipelineStore wires the pipeline endpoints (list/get/put/delete
// and the pipeline-read path of trigger). Gate shape mirrors
// WithProjectReader.
func (s *Server) WithPipelineStore(p PipelineStore) *Server {
	s.pipelines = p
	return s
}

// WithCommitProbe lets POST …/state/abandon say which tables were committed.
func (s *Server) WithCommitProbe(p CommitProbe) *Server {
	s.commitProbe = p
	return s
}

// WithRunReader wires the read-only run endpoints (list/get). Trigger
// and cancel flow through WithRunBackend.
func (s *Server) WithRunReader(r RunReader) *Server {
	s.runs = r
	return s
}

// WithStorage enables the /api/v1/storage/* routes backed by a
// storage.Service. When nil, the catch-all /api/v1/storage/
// handler returns 503 so callers get a predictable response instead of
// a 404 and the rest of pipeline-api keeps serving.
func (s *Server) WithStorage(svc *storage.Service) *Server {
	s.storage = svc
	return s
}

// WithCLIClusterInfo wires the deploy-time public URL of lakekeeper and
// the warehouse name that `POST /api/v1/auth/token` returns in its
// response body so the CLI can talk to lakekeeper directly. Empty values
// are tolerated — the endpoint stays registered
// and emits "" so callers can still get a token; they fall back to the
// CLI's own configured cluster info.
func (s *Server) WithCLIClusterInfo(lakekeeperPublicURL, warehouseName string) *Server {
	s.cliLakekeeperURL = lakekeeperPublicURL
	s.cliWarehouseName = warehouseName
	return s
}

// WithProjectGate wires the shared project-authz + warehouse prologue
// (RFC 025 §4.6 amendment) used by the storage handlers' resolveProject /
// resolveWarehouse. main.go builds ONE Gate instance in the lakekeeper
// wiring block; Task 0.4 (the query proxy) reuses the same instance. When
// nil, resolveProject soft-degrades to 503 instead of nil-derefing.
func (s *Server) WithProjectGate(g *projectgate.Gate) *Server {
	s.projectGate = g
	return s
}

// WithQueryService wires the pre-built http.Handler for
// POST /api/v1/projects/{pid}/query.
// The handler must have been constructed by the caller (e.g. via
// queryproxy.Handler in main.go) so that construction errors surface as a
// normal return error at config time rather than a panic at request time.
// When h is nil, the endpoint is left unregistered (callers get 404).
// The route is also gated on a non-nil UserResolver (WithUserResolver) so the
// auth.WithUser middleware can identify the caller.
func (s *Server) WithQueryService(h http.Handler) *Server {
	s.queryHandler = h
	return s
}

// WithQueryCore wires the same *queryproxy.Core queryHandler was built
// from (Task 3.1), so the storage-preview handler can drive Core.Preview
// directly instead of going through the console's HTTP request/response
// path. When c is nil, the storage-handler construction leaves
// HTTPHandlers.Query as the nil interface (never set it to a typed-nil
// *queryproxy.Core) so Preview's `h.Query == nil` check still works.
func (s *Server) WithQueryCore(c *queryproxy.Core) *Server {
	s.queryCore = c
	return s
}

// WithLocalQueryMint wires the pre-built http.Handler for
// POST /api/v1/query/token (RFC 022 §5.3): the per-invocation query-JWT mint
// endpoint the laptop-side `datuplet-query` CLI calls. Unlike WithQueryService,
// the handler should be wired whenever a signer exists — the endpoint is
// registered and returns a 403 refusal when the allowClientSideQuery policy is
// off (NOT a 404), because the client expects a clear refusal rather than a
// missing route. The route is gated on a non-nil UserResolver (WithUserResolver)
// so the auth.WithUser middleware can identify the caller. When h is nil, the
// route is left unregistered.
func (s *Server) WithLocalQueryMint(h http.Handler) *Server {
	s.localQueryMintHandler = h
	return s
}

// WithSecrets wires the project-scoped secrets endpoints
// (GET/PUT/DELETE /api/v1/projects/{pid}/secrets...). k8sClient lazily
// ensures the project namespace + managed Secret exist and applies the
// per-key merge-PATCHes; clock supplies "now" for the
// "datuplet.io/updated-<key>" annotation so tests get deterministic
// timestamps instead of the handler reading time.Now() itself. When
// k8sClient is nil, the secrets routes are left unregistered.
func (s *Server) WithSecrets(k8sClient client.Client, clock func() time.Time) *Server {
	s.secretsK8s = k8sClient
	s.secretsClock = clock
	return s
}

// WithRegistry wires pipeline-api's view of the component registry. Resolve
// is threaded into ValidatePipeline on the pipeline save path (PUT
// /api/v1/projects/{pid}/pipelines/{name}); List backs the
// GET /api/v1/components catalog routes, which register only when both this
// and WithUserResolver are wired. When nil (the default), the catalog
// routes stay unregistered and pipeline saves validate with a nil
// RegistryView, matching R5's pre-registry behavior.
func (s *Server) WithRegistry(r ComponentRegistry) *Server {
	s.registry = r
	return s
}

// WithServerAdmin wires the platform-superadmin checker used by the
// mustBeSuperadmin guard and the is_superadmin flag on GET /api/v1/auth/me.
// When nil (authz disabled), the guard returns 503, is_superadmin degrades to
// false, and the superadmin-gated admin routes stay unregistered.
func (s *Server) WithServerAdmin(c authz.ServerAdminChecker) *Server {
	s.serverAdmin = c
	return s
}

// WithComponentAdmin wires the write seam behind the superadmin-gated
// PUT/DELETE /api/v1/admin/components/{name} routes. Production passes a
// *registry.Writer over the ComponentDefinition K8s client. When nil, those
// routes stay unregistered — same soft-degrade gate as WithK8sClient.
func (s *Server) WithComponentAdmin(w ComponentRegistryWriter) *Server {
	s.componentAdmin = w
	return s
}

// WithPipelinePolicy wires the chart-configured pipeline-policy bounds (RFC 026
// §4.6) consumed by the PUT /api/v1/projects/{pid}/pipelines/{name} diff-gate:
// a non-superadmin whose gateway knobs exceed a bound gets a 403. main.go builds
// the *Policy from the PIPELINE_POLICY_* env vars. When nil (no env / all
// bounds zero), bound checks are disabled — ValidateTyped treats a nil *Policy
// as "no policy".
func (s *Server) WithPipelinePolicy(p *validate.Policy) *Server {
	s.policy = p
	return s
}

// WithGatewayLimits wires the ceilings of the gateways. Nil disables the check.
func (s *Server) WithGatewayLimits(l *validate.Limits) *Server {
	s.limits = l
	return s
}

// WithApps wires the user-apps control plane (RFC 028): the Postgres-backed
// apps store and the app-identity manager (FGA registration + impersonation
// minting). Both are required — when either is nil the author routes under
// /api/v1/projects/{pid}/apps stay unregistered (callers get 404).
func (s *Server) WithApps(store *apps.Store, identity apps.IdentityManager) *Server {
	s.appsStore = store
	s.appsIdentity = identity
	return s
}

// WithAppsInternal wires the app-worker-facing internal API (RFC 028 §5.2):
// the six /internal/v1/* routes, gated on one shared service credential.
// token is loaded from DATUPLET_APPS_INTERNAL_TOKEN_FILE
// (apps.ServiceTokenFromEnv) — when nil, the internal routes stay
// unregistered. Registration also requires the WithApps deps, since every
// internal route reads the apps store.
func (s *Server) WithAppsInternal(token *apps.ServiceToken) *Server {
	s.appsInternalToken = token
	return s
}

// WithPreviews wires the pipeline preview routes. When svc is nil, they stay
// unregistered.
func (s *Server) WithPreviews(svc *preview.Service) *Server {
	if svc != nil {
		s.previews = svc
	}
	return s
}

// Handler returns the configured http.Handler for the server.
// Authenticated routes only register when a UserResolver is present —
// the /healthz endpoint remains available without one so smoke tests of
// the binary still work.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /healthz/authz", s.handleHealthzAuthz)
	mux.HandleFunc("GET /api/v1/version", s.handleVersion)
	// /metrics is registered unconditionally — useful even in reduced
	// (DB-less) mode. The pipeline-observer serves its own metrics on
	// :8081; pipeline-api's metrics land here on the main mux.
	mux.Handle("GET /metrics", promhttp.Handler())

	// JWKS endpoint is public: no DB or auth required, just a signing key.
	// OIDC discovery doc is also public — lakekeeper polls it to discover jwks_uri.
	if s.signer != nil {
		mux.HandleFunc("GET /api/v1/auth/jwks.json", s.handleJWKS)
		if s.publicURL != "" {
			mux.HandleFunc("GET /.well-known/openid-configuration", s.handleOIDCDiscovery)
		}
	}
	// login/logout only register when the resolver supports an interactive
	// password flow — local mode has no sessions to create or destroy.
	if s.resolver != nil && s.resolver.SupportsLogin() {
		mux.HandleFunc("POST /api/v1/auth/login", s.handleLogin)
		mux.HandleFunc("POST /api/v1/auth/logout", s.handleLogout)
	}

	// `POST /api/v1/auth/token` is the password-grant equivalent of /login
	// but returns a 1h JWT for the `datuplet run --remote` flow instead of
	// setting a session cookie. Requires a signer (to mint) and a DB pool
	// (to look up the user). It is NOT gated on the resolver — the
	// email+password IS the authentication
	// here. We only register the route when both the signer and the DB
	// pool are present so the handler can mint and authenticate; absent
	// either, callers get a clear 404.
	if s.signer != nil && s.db != nil {
		mux.HandleFunc("POST /api/v1/auth/token", s.handleCLIToken)
	}

	if s.resolver != nil {
		// /me is behind WithUser middleware — needs a resolver but not a DB.
		mux.Handle("GET /api/v1/auth/me", s.withUserAuthz(http.HandlerFunc(s.handleMe)))
	}

	// Project/pipeline/run handlers gate on s.authzr.
	// Each handler does its own per-relation Check via authzr inline.
	// The middleware just resolves the user.
	if s.resolver != nil && s.authzr != nil && s.projects != nil {
		mux.Handle("GET /api/v1/projects", s.withUserAuthz(http.HandlerFunc(s.handleListProjects)))
		mux.Handle("GET /api/v1/projects/{id}", s.withUserAuthz(http.HandlerFunc(s.handleGetProject)))
	}

	if s.resolver != nil && s.authzr != nil && s.pipelines != nil {
		// Registered before the {name} PUT route: "validate" is a reserved
		// pipeline name (handlePutPipeline rejects it), so the literal
		// segment here can never collide with a create/update by that name.
		// Different HTTP method (POST vs PUT) means there's no mux ambiguity
		// either way, but the ordering documents the intent.
		mux.Handle("POST /api/v1/projects/{pid}/pipelines/validate", s.withUserAuthz(http.HandlerFunc(s.handleValidatePipeline)))
		mux.Handle("PUT /api/v1/projects/{pid}/pipelines/{name}", s.withUserAuthz(http.HandlerFunc(s.handlePutPipeline)))
		mux.Handle("GET /api/v1/projects/{pid}/pipelines", s.withUserAuthz(http.HandlerFunc(s.handleListPipelines)))
		mux.Handle("GET /api/v1/projects/{pid}/pipelines/{name}", s.withUserAuthz(http.HandlerFunc(s.handleGetPipeline)))
		mux.Handle("DELETE /api/v1/projects/{pid}/pipelines/{name}", s.withUserAuthz(http.HandlerFunc(s.handleDeletePipeline)))
	}

	// Component checkpoints and unresolved commits. Read needs what reading the
	// pipeline needs, a change what saving it needs.
	if s.resolver != nil && s.authzr != nil && s.projects != nil && s.db != nil {
		mux.Handle("GET /api/v1/projects/{pid}/pipelines/{name}/state", s.withUserAuthz(http.HandlerFunc(s.handleGetPipelineState)))
		mux.Handle("POST /api/v1/projects/{pid}/pipelines/{name}/state/reset", s.withUserAuthz(http.HandlerFunc(s.handleResetPipelineState)))
		mux.Handle("POST /api/v1/projects/{pid}/pipelines/{name}/state/abandon", s.withUserAuthz(http.HandlerFunc(s.handleAbandonPipelineState)))
	}

	// User-apps author routes (RFC 028 §5.1). Same gate shape as the
	// pipeline block above plus the two apps-specific deps; the handler set
	// owns its own route list (apps.Handlers.Register) and runs the same
	// project-scoped FGA relations the pipeline routes use.
	if s.resolver != nil && s.authzr != nil && s.projects != nil && s.appsStore != nil && s.appsIdentity != nil {
		appHandlers := &apps.Handlers{
			Store:    s.appsStore,
			Identity: s.appsIdentity,
			Authz:    s.authzr,
			Projects: appsProjectLookup{projects: s.projects},
		}
		appHandlers.Register(mux, s.withUserAuthz)
	}

	// User-apps internal API (RFC 028 §5.2) — the six worker-facing routes
	// app-worker calls. Deliberately a SIBLING block to the author routes
	// above: different caller (the app-worker process, not a platform user),
	// different credential (one shared service token, not a session), and a
	// different error envelope. It registers on this same mux — there is no
	// separate internal listener — so the service-credential gate is applied
	// inside RegisterInternal rather than here, making an unauthenticated
	// internal route impossible to register by accident.
	if s.resolver != nil && s.authzr != nil && s.projects != nil &&
		s.appsStore != nil && s.appsIdentity != nil && s.appsInternalToken != nil {
		internalHandlers := &apps.InternalHandlers{
			Store:    s.appsStore,
			Identity: s.appsIdentity,
			Authz:    s.authzr,
			Projects: appsProjectLookup{projects: s.projects},
			Resolver: s.resolver,
			Token:    s.appsInternalToken,
		}
		internalHandlers.RegisterInternal(mux, s.requireAuthz)
	}

	// Project-secrets handlers gate on s.secretsK8s in addition to the
	// standard resolver/authzr/projects trio — mirrors the pipeline routes'
	// gate shape above.
	if s.resolver != nil && s.authzr != nil && s.projects != nil && s.secretsK8s != nil {
		mux.Handle("GET /api/v1/projects/{pid}/secrets", s.withUserAuthz(http.HandlerFunc(s.handleListSecrets)))
		mux.Handle("PUT /api/v1/projects/{pid}/secrets/{key}", s.withUserAuthz(http.HandlerFunc(s.handlePutSecret)))
		mux.Handle("DELETE /api/v1/projects/{pid}/secrets/{key}", s.withUserAuthz(http.HandlerFunc(s.handleDeleteSecret)))
	}

	if s.resolver != nil && s.authzr != nil && s.runs != nil {
		mux.Handle("GET /api/v1/projects/{pid}/runs",
			s.withUserAuthz(http.HandlerFunc(s.handleListRuns)))
		mux.Handle("GET /api/v1/projects/{pid}/runs/{id}",
			s.withUserAuthz(http.HandlerFunc(s.handleGetRun)))
		if s.db != nil && s.pipelines != nil {
			mux.Handle("GET /api/v1/projects/{pid}/runs/{id}/commits",
				s.withUserAuthz(http.HandlerFunc(s.handleGetRunCommits)))
		}
	}

	if s.resolver != nil && s.authzr != nil && s.backend != nil {
		mux.Handle("POST /api/v1/projects/{pid}/runs/{id}/cancel",
			s.withUserAuthz(http.HandlerFunc(s.handleCancelRun)))
	}
	if s.resolver != nil && s.authzr != nil && s.backend != nil && s.pipelines != nil {
		mux.Handle("POST /api/v1/projects/{pid}/pipelines/{name}/runs",
			s.withUserAuthz(http.HandlerFunc(s.handleTriggerRun)))
	}

	// Preview routes. s.projects backs mustHaveRelation's project lookup.
	if s.previews != nil && s.resolver != nil && s.authzr != nil && s.projects != nil {
		mux.Handle("POST /api/v1/projects/{pid}/previews", s.withUserAuthz(http.HandlerFunc(s.handleCreatePreview)))
		mux.Handle("GET /api/v1/projects/{pid}/previews", s.withUserAuthz(http.HandlerFunc(s.handleListPreviews)))
		mux.Handle("DELETE /api/v1/projects/{pid}/previews", s.withUserAuthz(http.HandlerFunc(s.handleDeletePreviewWorkspace)))
		mux.Handle("GET /api/v1/projects/{pid}/previews/{id}", s.withUserAuthz(http.HandlerFunc(s.handleGetPreview)))
		mux.Handle("DELETE /api/v1/projects/{pid}/previews/{id}", s.withUserAuthz(http.HandlerFunc(s.handleDeletePreview)))
		mux.Handle("POST /api/v1/projects/{pid}/previews/{id}/cancel", s.withUserAuthz(http.HandlerFunc(s.handleCancelPreview)))
	}

	// Component catalog routes: any authenticated user (WithUser only — no
	// project-scoped authz check, spec §4.7's shared picker).
	if s.resolver != nil && s.registry != nil {
		mux.Handle("GET /api/v1/components", auth.WithUser(s.resolver, http.HandlerFunc(s.handleListComponents)))
		mux.Handle("GET /api/v1/components/{name}", auth.WithUser(s.resolver, http.HandlerFunc(s.handleGetComponent)))
	}

	// Superadmin-gated component registry mutation routes (RFC 026 P3).
	// Registered only when the resolver, superadmin checker, and registry
	// writer are all wired; the handlers themselves run mustBeSuperadmin so
	// a request that reaches them is still gated on the FGA server.admin
	// relation.
	if s.resolver != nil && s.serverAdmin != nil && s.componentAdmin != nil {
		mux.Handle("PUT /api/v1/admin/components/{name}", s.withUserAuthz(http.HandlerFunc(s.handlePutComponentDefinition)))
		mux.Handle("DELETE /api/v1/admin/components/{name}", s.withUserAuthz(http.HandlerFunc(s.handleDeleteComponentDefinition)))
	}

	// Query service route. When a pre-built queryHandler + resolver are wired,
	// register POST /api/v1/projects/{pid}/query behind auth.WithUser
	// middleware. {pid} is resolved + authorized by the query proxy's
	// projectgate.Gate (RFC 025 §4.6 amendment) — the same gate the storage
	// handlers use.
	// The handler is constructed in main.go at config time (same pattern as
	// storage.NewForLakekeeper), so no construction can fail here.
	// Absent env → queryHandler is nil → route stays unregistered (404).
	if s.queryHandler != nil && s.resolver != nil {
		mux.Handle("POST /api/v1/projects/{pid}/query", s.withUserAuthz(s.queryHandler))
	}

	// App-principal query route (RFC 028 P5): app-worker presents an app's
	// own impersonation JWT (token_kind=app) directly as its Authorization
	// bearer credential, in place of a platform session — an app has no
	// *store.User row for auth.WithUser to resolve. Registered whenever the
	// query service itself is configured (the same *queryproxy.Core the
	// browser route above wraps), independent of s.resolver: app renders
	// never touch the session/cookie machinery. queryCore.AppHTTPHandler
	// verifies the JWT itself (signature, kid, iss, aud, token_kind,
	// exp/nbf) and re-runs the SAME projectgate.Gate FGA check the browser
	// route runs, so an app can reach nothing beyond its viewer grant.
	if s.queryCore != nil {
		mux.Handle("POST /internal/v1/projects/{pid}/query", s.requireAuthz(s.queryCore.AppHTTPHandler()))
	}

	if s.signer != nil && s.db != nil {
		s.registerCommitRoutes(mux)
	}

	// Local query-JWT mint route (RFC 022 §5.3). Registered whenever the
	// handler + resolver are wired — the handler itself returns a 403 refusal
	// when the allowClientSideQuery policy is off (NOT a 404), so the
	// `datuplet-query` CLI gets a clear refusal. Behind auth.WithUser: the
	// caller authenticates with the api-token bearer (aud=datuplet-api).
	if s.localQueryMintHandler != nil && s.resolver != nil {
		mux.Handle("POST /api/v1/query/token", s.withUserAuthz(s.localQueryMintHandler))
	}

	// Storage routes. When a storage.Service + resolver + authzr
	// are wired, we register the four read-only /api/v1/storage endpoints
	// behind the standard auth.WithUser middleware; the handler's own
	// project membership check enforces per-project access. When unwired
	// (envs absent), register a catch-all 503 under /api/v1/storage/ so
	// clients get a predictable response instead of a 404.
	switch {
	case s.storage != nil && s.resolver != nil && s.authzr != nil:
		h := &storage.HTTPHandlers{
			Svc:      s.storage,
			Emails:   pgxEmailLookup{pool: s.db},
			Gate:     s.projectGate,
			DB:       s.db,
			Runs:     s.backend,
			Registry: s.registry,
		}
		if s.queryCore != nil {
			h.Query = s.queryCore
		}
		mux.Handle("GET /api/v1/storage/projects/{pid}/tables",
			s.withUserAuthz(http.HandlerFunc(h.ListTables)))
		mux.Handle("GET /api/v1/storage/projects/{pid}/tables/{ns}/{t}/info",
			s.withUserAuthz(http.HandlerFunc(h.TableInfo)))
		mux.Handle("GET /api/v1/storage/projects/{pid}/tables/{ns}/{t}/schema",
			s.withUserAuthz(http.HandlerFunc(h.TableSchema)))
		mux.Handle("GET /api/v1/storage/projects/{pid}/tables/{ns}/{t}/preview",
			s.withUserAuthz(http.HandlerFunc(h.Preview)))
		mux.Handle("GET /api/v1/storage/projects/{pid}/tables/{ns}/{t}/snapshots",
			s.withUserAuthz(http.HandlerFunc(h.Snapshots)))
		// The one destructive storage route. Its handler requires FGA
		// data_admin rather than the membership the reads use.
		mux.Handle("DELETE /api/v1/storage/projects/{pid}/tables/{ns}/{t}",
			s.withUserAuthz(http.HandlerFunc(h.DeleteTable)))
		mux.Handle("POST /api/v1/storage/projects/{pid}/tables/{ns}/{t}/compact",
			s.withUserAuthz(http.HandlerFunc(h.CompactTable)))
	default:
		mux.HandleFunc("GET /api/v1/storage/", func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "storage endpoints are not configured on this pipeline-api instance", http.StatusServiceUnavailable)
		})
	}

	// Static UI. Registered with a single "GET /ui/" pattern — Go 1.22's
	// routing makes it match every /ui/<anything> subpath. The handler
	// itself decides whether to serve a real file or fall back to
	// index.html for SPA deep-links.
	if s.staticDir != "" {
		mux.Handle("GET /ui/", s.staticHandler())
	}

	return mux
}

// withUserAuthz is the middleware of every platform-user route that depends on
// authorization.
func (s *Server) withUserAuthz(next http.Handler) http.Handler {
	return s.requireAuthz(auth.WithUser(s.resolver, next))
}

// requireAuthz answers 503 until authorization is ready.
func (s *Server) requireAuthz(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !s.isAuthzReady() {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{
				"error": "authorization is not ready yet, retry later",
				"kind":  "authz_not_ready",
			})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) isAuthzReady() bool {
	if s.authzReady == nil {
		return true
	}
	select {
	case <-s.authzReady:
		return true
	default:
		return false
	}
}

// handleHealthzAuthz reports whether authorization works. It is separate from
// /healthz because pod readiness must not wait for it.
func (s *Server) handleHealthzAuthz(w http.ResponseWriter, _ *http.Request) {
	switch {
	case s.authzr == nil:
		writeJSON(w, http.StatusOK, map[string]string{"authz": "disabled"})
	case !s.isAuthzReady():
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"authz": "not_ready"})
	default:
		writeJSON(w, http.StatusOK, map[string]string{"authz": "ready"})
	}
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, 200, map[string]string{"status": "ok"})
}
