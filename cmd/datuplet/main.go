// Package main provides the datuplet CLI.
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"time"
)

func main() {
	loginCmd := flag.NewFlagSet("login", flag.ExitOnError)
	loginRemote := loginCmd.String("remote", "", "pipeline-api URL (required)")
	loginEmail := loginCmd.String("email", "", "Email address (required with --password-stdin)")
	loginPasswordStdin := loginCmd.Bool("password-stdin", false, "Read the password from stdin (one line, no prompt); requires --email")

	triggerCmd := flag.NewFlagSet("trigger", flag.ExitOnError)
	triggerRemote := triggerCmd.String("remote", "", "pipeline-api URL (required)")
	triggerTokenFile := triggerCmd.String("token-file", "", "Path to JWT token file (default: ~/.datuplet/token)")
	triggerProject := triggerCmd.String("project", "", "Project name (auto-defaulted if you have exactly one)")
	triggerWait := triggerCmd.Bool("wait", false, "Block until the run reaches a terminal phase")
	triggerTimeout := triggerCmd.Duration("timeout", time.Hour, "Hard cap on --wait; cancels the run cluster-side on expiry")
	triggerJSON := triggerCmd.Bool("json", false, "Structured JSON output")
	triggerFullRefresh := triggerCmd.Bool("full-refresh", false, "Read every read.mode new input in full again, replace the append outputs of those components, and ignore component state")

	storageCmd := flag.NewFlagSet("storage", flag.ExitOnError)
	storageRemote := storageCmd.String("remote", "", "pipeline-api URL (required)")
	storageTokenFile := storageCmd.String("token-file", "", "Path to JWT token file (default: ~/.datuplet/token)")
	storageProject := storageCmd.String("project", "", "Project name (auto-defaulted if you have exactly one)")
	storageRows := storageCmd.Int("rows", 0, "Max preview rows (sample subcommand only; 0 = server default)")
	storageConfirm := storageCmd.String("confirm", "", "Retype <ns>.<table> to confirm `delete` (required; no undo)")

	storageWait := storageCmd.Bool("wait", false, "Block until the compaction run is terminal (compact subcommand only)")
	storageTimeout := storageCmd.Duration("timeout", time.Hour, "Cap on --wait (compact subcommand only); on expiry the run keeps going")
	storageJSON := storageCmd.Bool("json", false, "Structured JSON output (compact subcommand only)")
	storageTargetMB := storageCmd.Int("target-file-size-mb", 0, "Target data file size in MiB (compact subcommand only; 0 = default)")

	queryCmd := flag.NewFlagSet("query", flag.ExitOnError)
	queryRemote := queryCmd.String("remote", "", "pipeline-api URL (required)")
	queryTokenFile := queryCmd.String("token-file", "", "Path to JWT token file (default: ~/.datuplet/token)")
	queryProject := queryCmd.String("project", "", "Project name (auto-defaulted if you have exactly one)")
	querySQL := queryCmd.String("sql", "", "Inline SQL to run (takes precedence over -f and stdin)")
	queryFile := queryCmd.String("f", "", "Path to a .sql file to run (used when --sql is empty)")
	queryFormat := queryCmd.String("format", "table", "Output format: table | csv | json")
	queryLocal := queryCmd.Bool("local", false, "Force local execution (requires the separate duckdb-enabled datuplet-query binary)")

	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	switch os.Args[1] {
	case "login":
		loginCmd.Parse(os.Args[2:])
		if *loginRemote == "" {
			fmt.Fprintln(os.Stderr, "Error: --remote is required")
			fmt.Fprintln(os.Stderr, "Usage: datuplet login --remote <pipeline-api-url>")
			os.Exit(1)
		}
		if err := runLogin(loginArgs{
			Remote:        *loginRemote,
			Email:         *loginEmail,
			PasswordStdin: *loginPasswordStdin,
			Stdin:         os.Stdin,
			Stdout:        os.Stdout,
			Stderr:        os.Stderr,
		}); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}

	case "trigger":
		names := parseInterspersed(triggerCmd, os.Args[2:])
		if *triggerRemote == "" && os.Getenv(envRemote) == "" {
			fmt.Fprintln(os.Stderr, "Error: --remote is required (or set $DATUPLET_REMOTE)")
			fmt.Fprintln(os.Stderr, "Usage: datuplet trigger --remote <pipeline-api-url> [--full-refresh --wait --timeout 1h --json --project <name>] <pipeline-name>")
			os.Exit(1)
		}
		if len(names) != 1 {
			fmt.Fprintln(os.Stderr, "Error: exactly one pipeline name is required")
			os.Exit(1)
		}
		if err := runTrigger(*triggerRemote, *triggerTokenFile, *triggerProject, names[0], *triggerFullRefresh, *triggerWait, *triggerTimeout, *triggerJSON); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}

	case "storage":
		storageCmd.Parse(os.Args[2:])
		if *storageRemote == "" && os.Getenv(envRemote) == "" {
			fmt.Fprintln(os.Stderr, "Error: --remote is required (or set $DATUPLET_REMOTE)")
			fmt.Fprintln(os.Stderr, "Usage: datuplet storage --remote <url> [--project N] [--rows N] <tables|info|schema|sample|history|delete|compact> [<ns>.<table>]")
			os.Exit(1)
		}
		if storageCmd.NArg() < 1 {
			fmt.Fprintln(os.Stderr, "Error: missing storage subcommand")
			os.Exit(1)
		}
		sub := storageCmd.Arg(0)
		var err error
		switch sub {
		case "tables":
			err = runStorageTables(*storageRemote, *storageTokenFile, *storageProject)
		case "info", "schema", "history", "sample", "delete", "compact":
			if storageCmd.NArg() < 2 {
				fmt.Fprintf(os.Stderr, "Error: %s requires <ns>.<table>\n", sub)
				os.Exit(1)
			}
			ref := storageCmd.Arg(1)
			switch sub {
			case "info":
				err = runStorageInfo(*storageRemote, *storageTokenFile, *storageProject, ref)
			case "schema":
				err = runStorageSchema(*storageRemote, *storageTokenFile, *storageProject, ref)
			case "history":
				err = runStorageHistory(*storageRemote, *storageTokenFile, *storageProject, ref)
			case "sample":
				err = runStorageSample(*storageRemote, *storageTokenFile, *storageProject, ref, *storageRows)
			case "compact":
				err = runStorageCompact(*storageRemote, *storageTokenFile, *storageProject, ref, *storageTargetMB, *storageWait, *storageTimeout, *storageJSON)
			case "delete":
				err = runStorageDelete(*storageRemote, *storageTokenFile, *storageProject, ref, *storageConfirm)
			}
		default:
			fmt.Fprintf(os.Stderr, "Error: unknown storage subcommand %q\n", sub)
			os.Exit(1)
		}
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}

	case "query":
		queryCmd.Parse(os.Args[2:])
		// --local does not need --remote: it routes nowhere (the root binary
		// is duckdb-free and errors clearly). The server-routing path does.
		if !*queryLocal && *queryRemote == "" && os.Getenv(envRemote) == "" {
			fmt.Fprintln(os.Stderr, "Error: --remote is required (omit it only with --local, or set $DATUPLET_REMOTE)")
			fmt.Fprintln(os.Stderr, `Usage: datuplet query --remote <url> [--project N] [--format table|csv|json] (--sql "..." | -f FILE | stdin)`)
			os.Exit(1)
		}
		if err := runQuery(*queryRemote, *queryTokenFile, *queryProject, *querySQL, *queryFile, *queryFormat, *queryLocal); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}

	case "pipeline":
		if err := runPipeline(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			// `validate` uses exitCodeErr to distinguish a transport/HTTP
			// failure (>=2) from "the pipeline is invalid" (plain error,
			// default exit 1) — spec §7.
			code := 1
			var ece *exitCodeErr
			if errors.As(err, &ece) {
				code = ece.code
			}
			os.Exit(code)
		}

	case "preview":
		if err := runPreview(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			code := 1
			var ece *exitCodeErr
			if errors.As(err, &ece) {
				code = ece.code
			}
			os.Exit(code)
		}

	case "components":
		if err := runComponents(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}

	case "runs":
		if err := runRuns(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}

	case "apps":
		if err := runApps(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			// exitCodeErr carries a non-default exit code for outcomes the
			// agent loop must distinguish from a generic failure: `apps
			// render`'s transport/HTTP failure (20, the repo's
			// FailedApplication band) vs. a render failure (plain error,
			// exit 1); `apps promote`'s 409 CAS conflict (9 — a retryable
			// "someone else promoted first" outcome, distinct from the
			// plain-error exit 1 every other promote failure uses). Same
			// mechanism as the "pipeline" case above.
			code := 1
			var ece *exitCodeErr
			if errors.As(err, &ece) {
				code = ece.code
			}
			os.Exit(code)
		}

	case "version":
		os.Exit(runVersion(os.Args[2:], os.Stdout, os.Stderr))

	case "help", "-h", "--help":
		printUsage()

	default:
		fmt.Printf("Unknown command: %s\n", os.Args[1])
		printUsage()
		os.Exit(1)
	}
}

// parseInterspersed parses fs from args, in which flags may also follow the
// positional arguments, and returns the latter. After -- all are positional. fs
// must exit on an error.
func parseInterspersed(fs *flag.FlagSet, args []string) []string {
	var positional []string
	for {
		_ = fs.Parse(args)
		if parsed := len(args) - fs.NArg(); fs.NArg() == 0 || parsed > 0 && args[parsed-1] == "--" {
			return append(positional, fs.Args()...)
		}
		positional = append(positional, fs.Arg(0))
		args = fs.Args()[1:]
	}
}

func printUsage() {
	fmt.Println(`datuplet - Data pipeline orchestrator

Usage:
  datuplet <command> [options]

Commands:
  login                  Authenticate to a Datuplet cluster (stores token + cluster config)
  trigger                Trigger a cluster-side pipeline run (via PipelineRun CRD)
  pipeline               CRUD for pipeline specs (list, get, put, delete, validate)
  preview                Run a pipeline doc against scratch tables (run, get, list, delete, cancel)
  runs                   List runs (filter by pipeline/phase) and get run detail + timeline
  components             Browse the component catalog (list, get --schema)
  apps                   Manage user apps (init, put, get, list, delete, render, promote, token)
  storage                Browse iceberg storage (tables, info, schema, sample, history)
  query                  Run ad-hoc SQL against the warehouse (routes to the server query service)
  version                Show version
  help                   Show this help

Options for 'login':
  -remote string         pipeline-api URL (required)
  -email string          Email address (required with --password-stdin)
  -password-stdin        Read the password from stdin (one line, no prompt); requires -email

Options for 'trigger':
  -remote string         pipeline-api URL (required; falls back to $DATUPLET_REMOTE, then ~/.datuplet/cluster.json)
  -project string        Project name (falls back to $DATUPLET_PROJECT; auto-defaulted if you have exactly one)
  -token-file string     Path to JWT/api-token file (falls back to $DATUPLET_API_TOKEN, then ~/.datuplet/api-token)
  -wait                  Block until the run reaches a terminal phase
  -timeout duration      Hard cap on --wait; cancels the run cluster-side on expiry (default 1h)
  -json                  Structured JSON output
  -full-refresh          Read every input in read.mode new in full again; append outputs of those components are replaced.
                         Components start from no state (their append outputs without a new input are appended to)
  <pipeline-name>        Pipeline name (positional; flags may come before or after it)

Options for 'storage':
  -remote string         pipeline-api URL (required; falls back to $DATUPLET_REMOTE, then ~/.datuplet/cluster.json)
  -project string        Project name (falls back to $DATUPLET_PROJECT; auto-defaulted if you have exactly one)
  -token-file string     Path to JWT/api-token file (falls back to $DATUPLET_API_TOKEN, then ~/.datuplet/api-token)
  -rows int              Max preview rows for 'sample' subcommand (0 = server default)
  <subcommand>           One of: tables | info | schema | sample | history | delete
  -confirm string        Retype <ns>.<table> to confirm 'delete' (required; deletes data files too, no undo)
  <ns>.<table>           Namespace.table reference (required for info/schema/sample/history)

Options for 'components':
  -remote string         pipeline-api URL (required; falls back to $DATUPLET_REMOTE, then ~/.datuplet/cluster.json)
  -token-file string     Path to JWT/api-token file (falls back to $DATUPLET_API_TOKEN, then ~/.datuplet/api-token)
  <subcommand>           One of: list | get
  list -json             Emit the catalog as JSON (table: NAME, DISPLAY, DEFAULT, IO, DEPRECATED)
  get <name>             Show one component's detail (always resolves the detail endpoint)
  get -version <v>       Resolve a specific version (default: registry defaultVersion, else highest stable)
  get -schema            Print the resolved version's configSchema verbatim (mutually exclusive with -json)
  Not project-scoped: no -project flag (spec RFC 027 §4.7 — shared catalog).

Options for 'apps':
  -remote string         pipeline-api URL (required; falls back to $DATUPLET_REMOTE, then ~/.datuplet/cluster.json)
  -project string        Project name (falls back to $DATUPLET_PROJECT; auto-defaulted if you have exactly one) — not used by 'init'
  -token-file string     Path to JWT/api-token file (falls back to $DATUPLET_API_TOKEN, then ~/.datuplet/api-token)
  <subcommand>           One of: init | put | get | list | delete | render | logs | promote | token
  init <dir>             Scaffold a new app in <dir> (no network; refuses a non-empty dir)
  put <name> --bundle <f> Upload a built bundle (see the scaffold's esbuild.mjs), moving 'draft' to it
                          Rejected locally above 5 MB, before any network call
  get <name>             Show one app's channels + versions
  list                   List apps in the current project
  delete <name>          Delete an app (non-interactive — no confirmation prompt)
  render <name>          Server-side render (the agent's test step): prints the OutputDoc
                          JSON on success; on failure, one {error,kind,request_id,author_log}
                          object. Exit 0 ok / 1 render failure / 20 transport failure
  --channel draft|production  Which channel render targets (default: production)
  --param k=v            Bind a render param (repeatable): --param days=7 --param country=DE
  logs <name>            Recent render logs; --request-id <id> returns one record (exit 1 if not found)
  promote <name>         CAS-repoint 'production': --version <hash> required,
                          --expected-production <hash> optional (omit on a first promote)
                          Exit 0 ok / 9 CAS conflict (re-fetch via 'get' and retry) / 1 other failure
  --version <hash>       Content hash to promote (64 hex chars, as printed by 'put'/'get')
  --expected-production <hash>  CAS precondition; omit on a first promote
  token create <name>    Mint a viewer token; prints vw_<id>.<secret> ONCE (never retrievable again)
  token list <name>      List this app's viewer token ids + created/revoked (never a secret)
  token delete <name> <token_id>  Revoke a viewer token (token_id must be a UUID)
  --json                 Emit JSON output (put, get, list, render, logs, promote, token create, token list)

Options for 'query':
  -remote string         pipeline-api URL (required unless --local; falls back to $DATUPLET_REMOTE, then ~/.datuplet/cluster.json)
  -project string        Project name (falls back to $DATUPLET_PROJECT; auto-defaulted if you have exactly one)
  -token-file string     Path to JWT/api-token file (falls back to $DATUPLET_API_TOKEN, then ~/.datuplet/api-token)
  -sql string            Inline SQL (takes precedence over -f and stdin)
  -f string              Path to a .sql file (used when --sql is empty; else stdin)
  -format string         Output format: table | csv | json (default: table)
  -local                 Force local execution (requires the separate duckdb-enabled datuplet-query binary)

Headless / agent auth (RFC 027 §7):
  DATUPLET_API_TOKEN     pipeline-api bearer token; precedence: -token-file > $DATUPLET_API_TOKEN > ~/.datuplet/api-token
  DATUPLET_REMOTE        pipeline-api URL; precedence: -remote > $DATUPLET_REMOTE > ~/.datuplet/cluster.json
  DATUPLET_PROJECT       Project name (resolved like -project) or UUID (fully-headless fast path only); precedence: -project > $DATUPLET_PROJECT > on-disk project resolution
  With all set, no ~/.datuplet state is needed. Use 'datuplet login -email <e> -password-stdin'
  for explicit non-interactive login instead.`)
}
