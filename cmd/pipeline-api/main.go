// Package main is the pipeline-api server entrypoint.
package main

import (
	"cmp"
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/datuplet/datuplet/pkg/gatewaylimits"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
	"github.com/datuplet/datuplet/pkg/pipeline/validate"
	"github.com/datuplet/datuplet/pkg/pipelineapi"
	"github.com/datuplet/datuplet/pkg/pipelineapi/auth"
	"github.com/datuplet/datuplet/pkg/pipelineapi/authz"
	pipelineapidb "github.com/datuplet/datuplet/pkg/pipelineapi/db"
	apihttp "github.com/datuplet/datuplet/pkg/pipelineapi/http"
	pkg8s "github.com/datuplet/datuplet/pkg/pipelineapi/k8s"
	"github.com/datuplet/datuplet/pkg/pipelineapi/lakekeeper"
	"github.com/datuplet/datuplet/pkg/pipelineapi/preview"
	"github.com/datuplet/datuplet/pkg/pipelineapi/projectgate"
	"github.com/datuplet/datuplet/pkg/pipelineapi/queryproxy"
	"github.com/datuplet/datuplet/pkg/pipelineapi/registry"
	"github.com/datuplet/datuplet/pkg/pipelineapi/runbackend"
	"github.com/datuplet/datuplet/pkg/pipelineapi/storage"
	"github.com/datuplet/datuplet/pkg/pipelineapi/store"
	"github.com/datuplet/datuplet/pkg/pipelineapi/tokens"

	// Blank-import the centralised iceberg-go IO scheme registration
	// package so this binary's `gs://` factory is the Datuplet override.
	// See pkg/datupleticeio/doc.go and RFC 019 §4.5.
	_ "github.com/datuplet/datuplet/pkg/datupleticeio"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	switch os.Args[1] {
	case "serve":
		if err := runServe(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "serve: %v\n", err)
			os.Exit(1)
		}
	case "admin":
		if err := runAdmin(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "admin: %v\n", err)
			os.Exit(1)
		}
	case "reap-once":
		if err := runReapOnce(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "reap-once: %v\n", err)
			os.Exit(1)
		}
	case "-h", "--help", "help":
		printUsage()
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand: %q\n\n", os.Args[1])
		printUsage()
		os.Exit(1)
	}
}

// runServe is the entrypoint for `pipeline-api serve`. It parses flags,
// loads config, and starts the cluster-mode server (K8s + Postgres).
func runServe(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	addr := fs.String("addr", "", "HTTP listen address (also PIPELINE_API_ADDR; default :8081)")
	_ = fs.Parse(args)

	cfg := pipelineapi.LoadConfig()
	if *addr != "" {
		cfg.Addr = *addr
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	return runServeCluster(ctx, cfg)
}

// runServeCluster wires Postgres + K8s and starts the HTTP server.
func runServeCluster(ctx context.Context, cfg pipelineapi.Config) error {
	fmt.Println("pipeline-api starting...")
	fmt.Printf("  Mode: cluster\n")
	fmt.Printf("  Addr: %s\n", cfg.Addr)

	limits, err := gatewayLimitsFromEnv()
	if err != nil {
		return err
	}

	var pool *pgxpool.Pool
	if cfg.DatabaseURL != "" {
		var err error
		pool, err = pipelineapidb.Open(ctx, cfg.DatabaseURL)
		if err != nil {
			return fmt.Errorf("open db: %w", err)
		}
		defer pool.Close()
		fmt.Println("  DB: connected")

		// NOTE: Migrations no longer run at startup. The chart's pre-install
		// hook Job (pipeline-api-migrate-job) runs migrations before this
		// binary starts; use `pipeline-api admin migrate` for manual runs.
	} else {
		fmt.Println("  DB: disabled (DATABASE_URL not set)")
	}

	var signer *tokens.Signer
	if cfg.SigningKeyFile != "" {
		var err error
		signer, err = tokens.LoadPrivateKeyFromPEMFile(cfg.SigningKeyFile, cfg.KeyID)
		if err != nil {
			return fmt.Errorf("load signing key: %w", err)
		}
		fmt.Printf("  Signer: loaded (kid=%s)\n", cfg.KeyID)
	} else {
		fmt.Println("  Signer: disabled (SIGNING_KEY_FILE not set)")
	}

	var k8sClient client.Client
	// restCfg also feeds the clientset the preview log tailer uses.
	var restCfg *rest.Config
	if cfg.InCluster || cfg.KubeconfigPath != "" {
		var err error
		restCfg, err = pkg8s.NewRESTConfig(pkg8s.ClientOpts{
			InCluster:      cfg.InCluster,
			KubeconfigPath: cfg.KubeconfigPath,
		})
		if err != nil {
			return fmt.Errorf("k8s client: %w", err)
		}
		k8sClient, err = client.New(restCfg, client.Options{Scheme: pkg8s.Scheme()})
		if err != nil {
			return fmt.Errorf("k8s client: %w", err)
		}
		fmt.Println("  K8s: connected")
	} else {
		fmt.Println("  K8s: disabled (no KUBECONFIG / in-cluster hint)")
	}

	// Build the FGA Authorizer. Required by both the K8sBackend (writes
	// synthetic-run-user tuples) and the HTTP handlers (per-relation Check).
	// Self-discovers store_id + model_id via OPENFGA_STORE_NAME +
	// OPENFGA_MODEL_VERSION. Soft-degrades when OPENFGA_MODEL_VERSION is
	// unset — handler routes that need authz stay unregistered. When it is
	// set, the store + pin may appear only after this binary starts
	// (Lakekeeper's migrate writes them, and Lakekeeper needs our OIDC
	// discovery to serve), so they are resolved in the background and
	// authz-dependent routes answer 503 until then.
	var authzr authz.Authorizer
	// serverAdmin memoizes the FGA server:<uuid> object and answers the
	// superadmin (server.admin) check for the REST admin endpoints + the
	// is_superadmin flag on /api/v1/auth/me. Constructed alongside the
	// authorizer so it shares the same FGA endpoint/store; nil when authz is
	// disabled, which leaves the superadmin routes unregistered.
	var serverAdmin authz.ServerAdminChecker
	// authzReady is closed once authorization works; nil when it is disabled.
	var authzReady <-chan struct{}
	{
		openfgaURL := os.Getenv("OPENFGA_URL")
		if openfgaURL == "" {
			openfgaURL = "http://openfga.openfga.svc.cluster.local:8080"
		}
		openfgaAPIKey := os.Getenv("OPENFGA_API_KEY")
		storeName := os.Getenv("OPENFGA_STORE_NAME")
		if storeName == "" {
			storeName = "datuplet" // default; chart sets it explicitly via platform.openfgaStoreName
		}
		modelVersion := os.Getenv("OPENFGA_MODEL_VERSION")

		if modelVersion != "" {
			deferred := authz.NewDeferred()
			go deferred.Run(ctx, func(ctx context.Context) (*authz.OpenFGAAuthorizer, error) {
				return authz.Connect(ctx, openfgaURL, openfgaAPIKey, storeName, modelVersion, 5*time.Second)
			}, 2*time.Second, 30*time.Second)
			authzr, serverAdmin, authzReady = deferred, deferred, deferred.Ready()
			fmt.Printf("  Authz: openfga (%s, store name=%s, model version=%s), resolving in background\n", openfgaURL, storeName, modelVersion)
		} else {
			log.Printf("authz disabled: OPENFGA_MODEL_VERSION not set (project/pipeline/run handlers stay unregistered)")
		}
	}

	// Lakekeeper URL is used by both the trigger warehouse resolver and the
	// storage service. Resolve it once here so both blocks share the same value.
	lakekeeperURL := os.Getenv("DATUPLET_LAKEKEEPER_URL")

	// Warehouse resolution is on the hot path of every storage + query
	// request; a hung lakekeeper management API must not pin handler
	// goroutines. Declared before BOTH resolver constructions (trigger +
	// storage) below so both share the same bounded client.
	warehouseHTTPClient := &http.Client{Timeout: 5 * time.Second}

	// K8s run lifecycle backend: the HTTP handler becomes a thin adapter
	// that calls this for trigger + cancel. Only constructed when we
	// have a k8s client, signer, and DB pool.
	var backend runbackend.Backend
	// triggerWarehouseResolver and projectNS are shared with the preview
	// service (below), which starts PipelineRuns the same way.
	var triggerWarehouseResolver func(ctx context.Context, lakekeeperProjectID string) (lakekeeper.Warehouse, error)
	var projectNS runbackend.ProjectNS
	if k8sClient != nil && signer != nil && pool != nil {
		// Warehouse resolver for the trigger path. Uses the triggering user's
		// impersonation token (same one the storage UI uses) — the handler
		// enforces `data_admin` before this code runs, which transitively
		// grants lakekeeper's `can_list_warehouses`. nil when
		// DATUPLET_LAKEKEEPER_URL is unset — K8sBackend soft-degrades to an
		// empty warehouse claim in that case.
		if lakekeeperURL != "" {
			triggerWarehouseResolver = storage.NewLakekeeperWarehouseResolver(storage.WarehouseResolverConfig{
				LakekeeperURL: lakekeeperURL,
				Minter: func(ctx context.Context) (tokens.ImpersonationToken, error) {
					return tokens.MintImpersonation(ctx, signer)
				},
				HTTPClient: warehouseHTTPClient,
			})
		}
		projectNS = runbackend.NewStoreProjectNS(pool, k8sClient)
		backend = runbackend.NewK8sBackend(runbackend.K8sOpts{
			Client:            k8sClient,
			RunInserter:       runbackend.NewStoreInserter(pool),
			ProjectNS:         projectNS,
			Minter:            runbackend.NewTokenMinter(signer),
			Audience:          cfg.Audience,
			DB:                pool,
			Authorizer:        authzr,
			WarehouseResolver: triggerWarehouseResolver,
		})
	}

	// Storage service: pipeline-api holds no long-lived S3 credentials.
	// Each storage request mints a short-lived impersonation JWT, calls
	// lakekeeper LoadTable, and reads parquet via the iceberg-go REST-
	// catalog table whose FS closure carries lakekeeper-vended STS creds
	// scoped to the table's S3 prefix. No S3_ACCESS_KEY / S3_SECRET_KEY
	// env vars are read. Warehouse name is resolved per-request via
	// lakekeeper — the multi-warehouse selector is deferred.
	//
	// NewForLakekeeper returns (nil, nil) when DATUPLET_LAKEKEEPER_URL is
	// empty — that's the soft-degrade signal; the server registers a
	// catch-all 503 on /api/v1/storage/.
	storageSvc, err := storage.NewForLakekeeper(lakekeeperURL)
	if err != nil {
		return fmt.Errorf("storage service: %w", err)
	}

	// warehouseResolver does per-request warehouse resolution and is shared by
	// the storage handlers and the query proxy — both consume it via projGate
	// (below), which wraps it as projGate.WarehouseFor.
	var warehouseResolver func(ctx context.Context, lakekeeperProjectID string) (lakekeeper.Warehouse, error)
	// pgxProjectIDFor maps a Datuplet project UUID to its lakekeeper project
	// UUID. Hoisted to this outer scope (not just inside the `if storageSvc
	// != nil` block below) because it also feeds projGate.
	var pgxProjectIDFor func(context.Context, uuid.UUID) (string, error)
	// projGate is the shared project-authz + warehouse prologue (RFC 025
	// §4.6 amendment) consumed by both the storage handlers and the query
	// proxy — built once below, only when lakekeeper wiring succeeds.
	var projGate *projectgate.Gate

	if storageSvc != nil {
		if signer == nil {
			log.Printf("storage proxy: signer not loaded — impersonation JWT minting unavailable; storage handlers will return 500 on every catalog call (check SIGNING_KEY_FILE)")
		} else {
			// Impersonation minter — mints a 60s JWT for the authenticated user
			// in ctx. Lakekeeper validates it, checks FGA grants, returns table
			// metadata + vended STS creds. Per-request; never cached across
			// requests (STS creds have their own TTL).
			//
			// RFC 028 P5: an app-render request has no *store.User to impersonate
			// (the app-query route bypasses auth.WithUser), but it carries its own
			// app-token — itself an aud=datuplet-catalog credential with the app's
			// FGA identity — which the app-query path stashes via
			// tokens.WithCatalogCredential. Prefer that when present so warehouse
			// resolution works for apps; every other path leaves it unset and
			// falls back to the user-impersonation mint (unchanged behaviour).
			impersonationMinter := func(ctx context.Context) (tokens.ImpersonationToken, error) {
				if tok := tokens.CatalogCredentialFromCtx(ctx); tok != "" {
					return tokens.ImpersonationToken(tok), nil
				}
				return tokens.MintImpersonation(ctx, signer)
			}
			// Pgx-backed resolver: maps Datuplet project UUID → lakekeeper Project UUID.
			// pool==nil here would mean DATABASE_URL was unset in cluster mode,
			// which runServeCluster hard-requires elsewhere — but failing
			// closed here too is cheap insurance: without the resolver,
			// catalog calls drop the x-project-id header and lakekeeper
			// would route every user to its default project, silently
			// bypassing per-project FGA grants. Refuse to wire the storage
			// proxy in that state so admins notice immediately.
			if pool == nil {
				return fmt.Errorf("storage proxy: cluster mode requires a Postgres pool to resolve lakekeeper_project_id; pool is nil — check DATABASE_URL")
			}
			pgxProjectIDFor = func(ctx context.Context, datupletProjectID uuid.UUID) (string, error) {
				p, err := store.GetProjectByID(ctx, pool, datupletProjectID)
				if err != nil {
					return "", err
				}
				return p.LakekeeperProjectID, nil
			}
			// Per-request warehouse resolution from lakekeeper. The resolver
			// picks the first warehouse the user has FGA visibility into for
			// the requested project; multi-warehouse selector is deferred.
			warehouseResolver = storage.NewLakekeeperWarehouseResolver(storage.WarehouseResolverConfig{
				LakekeeperURL: lakekeeperURL,
				Minter:        impersonationMinter,
				HTTPClient:    warehouseHTTPClient,
			})
			storageSvc.WithLakekeeper(lakekeeperURL, impersonationMinter, pgxProjectIDFor, warehouseResolver)
			projGate = &projectgate.Gate{
				LakekeeperProjectIDFor: pgxProjectIDFor,
				Authorizer:             authzr,
				WarehouseFor:           warehouseResolver,
			}
		}
		fmt.Printf("  Storage catalog: %s (warehouse: per-request)\n", lakekeeperURL)
	} else {
		log.Printf("storage proxy not wired: DATUPLET_LAKEKEEPER_URL=%q (storage handlers return 503 — set the env var in your deployment manifest)",
			lakekeeperURL)
	}

	// Query service: POST /api/v1/projects/{pid}/query ad-hoc SQL queries on
	// lakekeeper tables. Routes to the query-worker Service with JWT
	// credentials. Soft-degrade when DATUPLET_QUERY_WORKER_URL is absent —
	// the endpoint stays unregistered (clients get 404).
	//
	// Warehouse: the query-worker must attach to a specific lakekeeper warehouse
	// to resolve table metadata. The warehouse now resolves per request via
	// projGate — the same project-authz + warehouse prologue the storage
	// handlers use (RFC 025 §4.6 amendment) — instead of a single static
	// warehouse configured at boot.
	//
	// The handler is built here at config time (same pattern as
	// storage.NewForLakekeeper) so that a present-but-invalid WorkerURL
	// hard-fails runServeCluster with a normal error rather than panicking at
	// request time. Absent env → soft-degrade → route unregistered → 404.
	var queryHandler http.Handler
	// queryCore is the same *queryproxy.Core queryHandler wraps (Task 3.1).
	// Shared with the storage-preview handler via WithQueryCore so previews
	// run through the query-worker instead of pipeline-api's own iceberg-go
	// scan path. Stays nil when the query block soft-degrades above.
	var queryCore *queryproxy.Core
	queryWorkerURL := os.Getenv("DATUPLET_QUERY_WORKER_URL")
	if queryWorkerURL != "" {
		switch {
		case lakekeeperURL == "":
			log.Printf("query service: DATUPLET_LAKEKEEPER_URL not set (query route unavailable); required for table catalog access")
		case authzr == nil:
			// authz stays nil when OPENFGA_MODEL_VERSION is unset (authz
			// disabled — main.go:172). The query route now enforces FGA
			// membership, so it soft-degrades with authz off.
			log.Printf("query service: authz disabled (OPENFGA_MODEL_VERSION unset) — query route unavailable")
		case projGate == nil:
			log.Printf("query service: project gate not wired (query route unavailable)")
		default:
			queryProxyCfg := queryproxy.Config{
				WorkerURL: queryWorkerURL,
				// The SAME gate instance the storage handlers use (Task
				// 0.2) — one seam, two consumers, drift impossible.
				Gate:                 projGate,
				DefaultTimeoutS:      envIntOr("DATUPLET_QUERY_DEFAULT_TIMEOUT_S", 0),      // 0 → use package default (60s)
				MaxTimeoutS:          envIntOr("DATUPLET_QUERY_MAX_TIMEOUT_S", 0),          // 0 → use package default (300s)
				DefaultMaxRows:       envIntOr("DATUPLET_QUERY_DEFAULT_MAX_ROWS", 0),       // 0 → use package default (1000)
				MaxMaxRows:           envIntOr("DATUPLET_QUERY_MAX_MAX_ROWS", 0),           // 0 → use package default (10000)
				DefaultMaxBytes:      envIntOr("DATUPLET_QUERY_DEFAULT_MAX_BYTES", 0),      // 0 → use package default (1 MiB)
				MaxMaxBytes:          envIntOr("DATUPLET_QUERY_MAX_MAX_BYTES", 0),          // 0 → use package default (10 MiB)
				PerPrincipalInflight: envIntOr("DATUPLET_QUERY_PER_PRINCIPAL_INFLIGHT", 0), // 0 → use package default (2)
			}
			// Build the core now so an invalid WorkerURL (e.g. unparseable URL)
			// surfaces as a runServeCluster error rather than a panic on first
			// request. Shared between the console query route (HTTPHandler())
			// and the storage-preview handler (Core.Preview directly).
			core, err := queryproxy.NewCore(queryProxyCfg, signer)
			if err != nil {
				return fmt.Errorf("query service: %w", err)
			}
			queryHandler = core.HTTPHandler()
			queryCore = core
			fmt.Printf("  Query service: %s (warehouse: per-request)\n", queryWorkerURL)
		}
	} else {
		log.Printf("query service not wired: DATUPLET_QUERY_WORKER_URL not set (query route returns 404)")
	}

	// Local query-JWT mint endpoint: POST /api/v1/query/token (RFC 022 §5.3).
	// The laptop-side `datuplet-query` CLI calls it per-invocation to obtain a
	// fresh short-lived query JWT for BYO-local (mode c) execution. Gated by the
	// allowClientSideQuery policy (DATUPLET_ALLOW_CLIENT_SIDE_QUERY), default
	// FALSE — an explicit operator opt-in. The endpoint is wired whenever the
	// signer exists so the policy-off path returns a clear 403 refusal (NOT a
	// 404): the refusal is server-enforced, so an old CLI cannot bypass it.
	var localQueryMintHandler http.Handler
	if signer != nil {
		allowClientSideQuery := envBoolOr("DATUPLET_ALLOW_CLIENT_SIDE_QUERY", false)
		localQueryMintHandler = apihttp.NewLocalQueryMintHandler(signer, allowClientSideQuery)
		if allowClientSideQuery {
			fmt.Printf("  Client-side query mint: ENABLED (POST /api/v1/query/token mints query JWTs)\n")
		} else {
			log.Printf("client-side query mint: DISABLED (POST /api/v1/query/token returns 403; set DATUPLET_ALLOW_CLIENT_SIDE_QUERY=true to opt in)")
		}
	}

	// Pipeline-policy gateway bounds (RFC 026 §4.4/§4.6). pipeline-api enforces
	// these on the PUT diff-gate: a non-superadmin whose gateway knobs exceed a
	// bound gets a 403. Each var is parsed base-10; unset/empty/malformed → 0 =
	// no bound on that knob. Consumed by the PUT handler via WithPipelinePolicy.
	pol := &validate.Policy{
		Gateway: validate.GatewayBounds{
			MaxChunkSize:      envInt64Or("PIPELINE_POLICY_GATEWAY_MAX_CHUNK_SIZE", 0),
			MaxTargetFileSize: envInt64Or("PIPELINE_POLICY_GATEWAY_MAX_TARGET_FILE_SIZE", 0),
		},
	}
	fmt.Printf("  Pipeline policy: gateway bounds chunkSize=%d targetFileSize=%d (0 = no bound)\n",
		pol.Gateway.MaxChunkSize, pol.Gateway.MaxTargetFileSize)

	// Pipeline previews: wired only alongside the run backend (K8s + DB +
	// signer) and the lakekeeper-backed storage service, whose impersonation
	// minter reads preview outputs as the requesting user. nil leaves the
	// /previews routes unregistered.
	var previewSvc *preview.Service
	if backend != nil && lakekeeperURL != "" && storageSvc != nil && storageSvc.Minter != nil {
		cs, err := kubernetes.NewForConfig(restCfg)
		if err != nil {
			return fmt.Errorf("preview log tailer: %w", err)
		}
		minter := storageSvc.Minter
		previewSvc = preview.New(preview.Deps{
			DB:                pool,
			K8s:               k8sClient,
			Authz:             authzr,
			Signer:            signer,
			ProjectNS:         projectNS,
			WarehouseResolver: triggerWarehouseResolver,
			Catalogs:          preview.NewRESTCatalogFactory(lakekeeperURL),
			UserCatalogToken: func(ctx context.Context) (string, error) {
				tok, err := minter(ctx)
				if err != nil {
					return "", err
				}
				return tok.Reveal(), nil
			},
			Sampler:  preview.NewQuerySampler(queryCore),
			Logs:     preview.NewClientsetLogTailer(cs),
			Caps:     previewCapsFromEnv(),
			Audience: cfg.Audience,
		})
		if queryCore == nil {
			log.Printf("previews: query service not wired — preview results carry no row samples")
		}
		fmt.Println("  Previews: enabled")
	} else {
		log.Printf("previews not wired: need K8s, DB, signer and DATUPLET_LAKEKEEPER_URL (preview routes return 404)")
	}

	// Lets `pipeline state --abandon` say which tables were committed.
	var commitProbe apihttp.CommitProbe
	if lakekeeperURL != "" && storageSvc != nil && storageSvc.Minter != nil && storageSvc.WarehouseResolver != nil {
		minter := storageSvc.Minter
		commitProbe = apihttp.NewCatalogCommitProbe(lakekeeperURL, func(ctx context.Context) (string, error) {
			tok, err := minter(ctx)
			if err != nil {
				return "", err
			}
			return tok.Reveal(), nil
		}, storageSvc.WarehouseResolver)
	}

	srv := apihttp.NewServer(pool).
		WithCookieSecure(cfg.CookieSecure).
		WithSigner(signer).
		WithK8sClient(k8sClient).
		WithPublicURL(cfg.PublicURL).
		WithStaticDir(cfg.UIDir).
		WithRunBackend(backend).
		WithPreviews(previewSvc).
		WithCommitProbe(commitProbe).
		WithStorage(storageSvc).
		// projGate is nil when lakekeeper wiring didn't complete (e.g. no
		// signer) — resolveProject soft-degrades to 503 in that case.
		WithProjectGate(projGate).
		WithAuthorizer(authzr).
		WithAuthzReady(authzReady).
		// Superadmin checker for the REST admin endpoints + the is_superadmin
		// flag on /api/v1/auth/me. nil (authz disabled) leaves the guard at
		// 503 and is_superadmin at false.
		WithServerAdmin(serverAdmin).
		// Pipeline-policy gateway bounds enforced on the PUT diff-gate for
		// non-superadmins (RFC 026 §4.6). all-zero pol = no bounds.
		WithPipelinePolicy(pol).
		WithGatewayLimits(limits).
		// Project-secrets endpoints reuse the same k8sClient as run-trigger
		// (WithK8sClient above) — one client, one credential set. nil
		// k8sClient (no KUBECONFIG / in-cluster hint) leaves the secrets
		// routes unregistered, same soft-degrade shape as WithK8sClient.
		WithSecrets(k8sClient, time.Now).
		// Cluster info is embedded in POST /api/v1/auth/token responses so
		// `datuplet run --remote` can reach lakekeeper. The lakekeeper URL
		// is the deployment-time public URL (distinct from
		// PIPELINE_API_PUBLIC_URL). Warehouse name is not a server-side env
		// var; it is resolved per-request via lakekeeper.
		WithCLIClusterInfo(cfg.LakekeeperPublicURL, "")
	// Component registry: GET /api/v1/components catalog routes + real
	// registry-aware validation on the pipeline save path (replaces R5's
	// temporary nil RegistryView). Same soft-degrade gate as WithK8sClient —
	// no K8s client means no ComponentDefinition access, so the catalog
	// routes stay unregistered and saves validate without registry checks.
	if k8sClient != nil {
		srv = srv.WithRegistry(registry.NewView(k8sClient, 0))
		// Superadmin-gated component registry writer (RFC 026 P3). Shares the
		// ComponentDefinition write path with the CLI `admin component
		// register` via registry.Upsert. Routes still gate on WithServerAdmin
		// + WithUserResolver, so no k8sClient means no writer means the admin
		// routes stay unregistered.
		srv = srv.WithComponentAdmin(registry.NewWriter(k8sClient))
	}
	// Query service: POST /api/v1/projects/{pid}/query ad-hoc SQL. Wired only
	// when DATUPLET_QUERY_WORKER_URL is set and handler construction succeeded
	// above. nil → route stays unregistered → 404.
	if queryHandler != nil {
		srv = srv.WithQueryService(queryHandler)
	}
	// Storage preview reads via the query-worker (RFC 025 Task 3.1). Shares
	// the same *queryproxy.Core the console query route uses. nil → the
	// storage handler leaves Query as the nil interface (server.go guards
	// on s.queryCore != nil), so preview soft-degrades to 501 query_disabled.
	if queryCore != nil {
		srv = srv.WithQueryCore(queryCore)
	}
	// Local query-JWT mint route. Wired whenever the signer exists; the
	// handler returns 403 when the allowClientSideQuery policy is off.
	if localQueryMintHandler != nil {
		srv = srv.WithLocalQueryMint(localQueryMintHandler)
	}
	// Cluster-mode auth: Postgres-backed resolver (session cookies) chained
	// with a bearer-JWT resolver so CLI subcommands (trigger, storage) can
	// authenticate via Authorization: Bearer <api_token> minted by
	// POST /api/v1/auth/token. The ChainResolver tries the bearer path
	// first, then falls through to the cookie path — browser sessions are
	// unaffected.
	if pool != nil {
		cookieResolver := auth.NewPostgresResolver(pool, cfg.CookieSecure)
		var chainedResolver auth.UserResolver
		if signer != nil {
			chainedResolver = &auth.ChainResolver{
				Resolvers: []auth.UserResolver{
					&auth.BearerJWTResolver{
						PublicKey: signer.Public(),
						KeyID:     signer.KeyID,
						Pool:      auth.NewPgxUserLookup(pool),
					},
					cookieResolver,
				},
				// cookieResolver owns Mode()/SupportsLogin() so the login route
				// and /auth/me mode reporting reflect deployment mode (cluster),
				// not the bearer side-channel.
				Primary: cookieResolver,
			}
		} else {
			chainedResolver = cookieResolver
		}
		projectReader := apihttp.NewPgxProjectReader(pool, authzr)
		srv = srv.
			WithUserResolver(chainedResolver).
			WithProjectReader(projectReader).
			WithPipelineStore(apihttp.NewPgxPipelineStore(pool)).
			WithRunReader(apihttp.NewPgxRunReader(pool))

		// User apps (RFC 028): the author routes AND the app-worker-facing
		// internal API. Both blocks stay unregistered without this call, so
		// omitting it 404s every app route in a real deployment.
		var err error
		srv, err = wireUserApps(srv, pool, authzr, signer, projectReader)
		if err != nil {
			return err
		}
	}
	if cfg.UIDir != "" {
		fmt.Printf("  UI: %s\n", cfg.UIDir)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	httpSrv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	// Observer is a separate Deployment (`cmd/pipeline-observer`) that
	// owns the informer cache + DB-writer lifecycle. Pipeline-api is
	// HTTP-only: trigger + cancel paths use k8sClient directly without an
	// informer; pipeline-observer mirrors PipelineRun status into Postgres
	// independently. Reaper runs as its own CronJob (`pipeline-api reap-once`).

	sweepCtx, stopSweep := context.WithCancel(ctx)
	defer stopSweep()
	if previewSvc != nil && authzReady != nil {
		go runWhenReady(sweepCtx, authzReady, func() { previewSvc.RunSweeper(sweepCtx, 60*time.Second) })
	}

	go func() {
		<-sigCh
		fmt.Println("\nReceived shutdown signal...")
		stopSweep()
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer shutdownCancel()
		_ = httpSrv.Shutdown(shutdownCtx)
	}()

	if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return fmt.Errorf("listen: %w", err)
	}
	return nil
}

// runWhenReady runs fn once ready is closed, or never if ctx ends first. A nil
// ready (authorization disabled) never runs fn.
func runWhenReady(ctx context.Context, ready <-chan struct{}, fn func()) {
	select {
	case <-ctx.Done():
		return
	case <-ready:
	}
	fn()
}

func printUsage() {
	fmt.Print(`pipeline-api — Datuplet central API

Usage:
  pipeline-api serve [--addr :8081]          Run the HTTP server (cluster mode)
  pipeline-api admin <command>               Admin operations
  pipeline-api reap-once [--max-age 24h]     Run the reaper once, then exit
                                             (used by the CronJob — see
                                             charts/datuplet/templates/reaper/cronjob.yaml)

Env:
  PIPELINE_API_ADDR           HTTP listen address (default :8081)
  DATABASE_URL                Postgres DSN
  PIPELINE_API_COOKIE_SECURE  Require HTTPS for session cookie (default false)
  REAPER_MAX_AGE              Default --max-age for reap-once (default 24h)
`)
}

// dbRunUpdater moved to pkg/pipelineapi/k8s/db_updater.go as
// pkg8s.NewDBRunUpdater so both `serve` and `reap-once` share the
// identity-validation + rv-plumbing logic.
//
// Note: the former `lookupOpenFGAStoreAndModel` helper (latest-model lookup)
// was removed — pipeline-api now uses `pkg/pipelineapi/authz.ResolveStoreAndModel`
// which queries the version-pin tuple instead of picking the latest model.

// envIntOr parses the env var as an int, returning def if absent or malformed.
func envIntOr(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if i, err := strconv.Atoi(v); err == nil {
			return i
		}
	}
	return def
}

// previewCapsFromEnv reads the preview caps; a malformed or negative value is
// logged and replaced by its default. 0 disables a cap.
func previewCapsFromEnv() store.PreviewCaps {
	capOr := func(key string, def int) int {
		v := os.Getenv(key)
		if v == "" {
			return def
		}
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			log.Printf("previews: invalid %s=%q, using default %d", key, v, def)
			return def
		}
		return n
	}
	return store.PreviewCaps{
		RunningPerWorkspace: capOr("DATUPLET_PREVIEW_MAX_RUNNING_PER_WORKSPACE", 2),
		RunningPerProject:   capOr("DATUPLET_PREVIEW_MAX_RUNNING_PER_PROJECT", 8),
		MaxPerProject:       capOr("DATUPLET_PREVIEW_MAX_PER_PROJECT", 50),
	}
}

// gatewayLimitsFromEnv returns the ceilings that the operator sets on the gateways,
// with the gateway's default for one that is unset. An invalid one is an error.
func gatewayLimitsFromEnv() (*validate.Limits, error) {
	upsert, err := gatewaylimits.Keys(gatewaylimits.UpsertMaxKeysEnv)
	if err != nil {
		return nil, err
	}
	pending, err := gatewaylimits.Keys(gatewaylimits.MaxPendingDeleteKeysEnv)
	if err != nil {
		return nil, err
	}
	return &validate.Limits{
		UpsertMaxKeys:        cmp.Or(upsert, iospec.DefaultMaxPendingDeleteKeys),
		MaxPendingDeleteKeys: cmp.Or(pending, iospec.DefaultMaxPendingDeleteKeys),
	}, nil
}

// envInt64Or parses the env var as a base-10 int64, returning def if absent or
// malformed. Used for the PIPELINE_POLICY_GATEWAY_* byte bounds.
func envInt64Or(key string, def int64) int64 {
	if v := os.Getenv(key); v != "" {
		if i, err := strconv.ParseInt(v, 10, 64); err == nil {
			return i
		}
	}
	return def
}

// envBoolOr reads a boolean env var. Only "true" and "1" enable; anything
// else (including unset, "false", "0", or a typo) returns def. The
// allowClientSideQuery policy is security-sensitive and default-off, so we
// treat unrecognised values as the safe default rather than erroring.
func envBoolOr(key string, def bool) bool {
	switch os.Getenv(key) {
	case "true", "1":
		return true
	case "":
		return def
	default:
		return false
	}
}
