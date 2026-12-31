package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"text/tabwriter"
	"time"
)

const pipelineStateUsage = "usage: datuplet pipeline state <name> [--component <c>] [--reset [--all] | --abandon] [-y] [--json]"

// The response shapes of pkg/pipelineapi/http/state_handlers.go.
type pipelineStateResponse struct {
	Components []componentState `json:"components"`
}

type componentState struct {
	Component   string          `json:"component"`
	Version     int64           `json:"version"`
	State       json.RawMessage `json:"state"`
	ActiveRunID string          `json:"active_run_id"`
	Checkpoints map[string]struct {
		Table      string `json:"table"`
		SnapshotID string `json:"snapshot_id"`
	} `json:"checkpoints"`
	LastCommit *struct {
		RunID       string    `json:"run_id"`
		CompletedAt time.Time `json:"completed_at"`
		Tables      []struct {
			Table      string `json:"table"`
			SnapshotID string `json:"snapshot_id"`
		} `json:"tables"`
	} `json:"last_commit"`
	Unresolved *struct {
		State      string    `json:"state"`
		Reason     string    `json:"reason"`
		RunID      string    `json:"run_id"`
		Tables     []string  `json:"tables"`
		PreparedAt time.Time `json:"prepared_at"`
	} `json:"unresolved"`
}

type abandonResult struct {
	Tables []struct {
		Table      string `json:"table"`
		Mode       string `json:"mode"`
		Status     string `json:"status"`
		SnapshotID string `json:"snapshot_id"`
	} `json:"tables"`
	Warning string `json:"warning"`
}

// runPipelineState implements `datuplet pipeline state <name>`: it shows the
// stored state, or with --reset or --abandon changes it.
func runPipelineState(args []string) error {
	var (
		component           string
		reset, abandon, all bool
		rest                []string
	)
	for i := 0; i < len(args); i++ {
		switch a := args[i]; {
		case a == "--component":
			if i+1 >= len(args) {
				return fmt.Errorf("--component requires a value")
			}
			i++
			component = args[i]
		case strings.HasPrefix(a, "--component="):
			component = strings.TrimPrefix(a, "--component=")
		case a == "--reset":
			reset = true
		case a == "--abandon":
			abandon = true
		case a == "--all":
			all = true
		default:
			rest = append(rest, a)
		}
	}
	positional, remote, tokenFile, project, _, _, asJSON, yes, err := parsePipelineFlags(rest)
	if err != nil {
		return err
	}
	switch {
	case len(positional) != 1:
		return fmt.Errorf("%s", pipelineStateUsage)
	case reset && abandon:
		return fmt.Errorf("--reset and --abandon exclude each other")
	case all && !reset:
		return fmt.Errorf("--all goes with --reset")
	case all && component != "":
		return fmt.Errorf("--all and --component exclude each other")
	case reset && !all && component == "":
		return fmt.Errorf("--reset needs --component <c> or --all")
	case abandon && component == "":
		return fmt.Errorf("--abandon needs --component <c>")
	}
	name := positional[0]

	resolved, err := loadRemoteArgs(remote, tokenFile, project)
	if err != nil {
		return err
	}
	if err := resolved.RequireAPIToken(); err != nil {
		return err
	}
	stateURL := pipelineURL(resolved.Remote, resolved.ID, name) + "/state"

	if !reset && !abandon {
		return showPipelineState(stateURL, resolved.APIToken, name, component, asJSON)
	}

	action, what := "reset", fmt.Sprintf("the checkpoints and state of component %q", component)
	if all {
		what = "the checkpoints and state of ALL components"
	}
	if abandon {
		action, what = "abandon", fmt.Sprintf("the unresolved commit of component %q (committed tables are not rolled back)", component)
	}
	if !yes {
		fmt.Fprintf(os.Stderr, "%s %s of pipeline %q in project %q? [y/N] ", action, what, name, resolved.ProjectName)
		line, _ := bufio.NewReader(os.Stdin).ReadString('\n')
		if a := strings.ToLower(strings.TrimSpace(line)); a != "y" && a != "yes" {
			return fmt.Errorf("aborted (pass --yes to skip the prompt)")
		}
	}

	change := map[string]any{"component": component}
	if all {
		change = map[string]any{"all": true}
	}
	reqBody, err := json.Marshal(change)
	if err != nil {
		return err
	}
	status, body, err := doAuthedRequest(context.Background(), http.MethodPost, stateURL+"/"+action,
		resolved.APIToken, "application/json", bytes.NewReader(reqBody))
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return stateHTTPError(action+" state", status, body)
	}
	if asJSON {
		fmt.Print(string(body))
		return nil
	}
	if reset {
		var r struct {
			Reset   int    `json:"reset"`
			Warning string `json:"warning"`
		}
		if err := json.Unmarshal(body, &r); err != nil {
			return fmt.Errorf("decode reset response: %w", err)
		}
		fmt.Printf("reset %d component(s)\n", r.Reset)
		if r.Warning != "" {
			fmt.Fprintf(os.Stderr, "warning: %s\n", r.Warning)
		}
		return nil
	}
	var r abandonResult
	if err := json.Unmarshal(body, &r); err != nil {
		return fmt.Errorf("decode abandon response: %w", err)
	}
	fmt.Printf("abandoned the commit of component %q\n", component)
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "TABLE\tMODE\tSTATUS\tSNAPSHOT")
	for _, t := range r.Tables {
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\n", t.Table, t.Mode, t.Status, dash(t.SnapshotID))
	}
	if err := w.Flush(); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "warning: %s\n", r.Warning)
	return nil
}

func stateHTTPError(what string, status int, body []byte) error {
	var e struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(body, &e) != nil || e.Error == "" {
		e.Error = string(body)
	}
	return fmt.Errorf("%s: HTTP %d: %s", what, status, e.Error)
}

func showPipelineState(stateURL, token, name, component string, asJSON bool) error {
	status, body, err := doAuthedRequest(context.Background(), http.MethodGet, stateURL, token, "", nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return stateHTTPError("get state", status, body)
	}
	if asJSON && component == "" {
		fmt.Print(string(body))
		return nil
	}
	var resp pipelineStateResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		return fmt.Errorf("decode state response: %w", err)
	}
	if component != "" {
		i := 0
		for i < len(resp.Components) && resp.Components[i].Component != component {
			i++
		}
		if i == len(resp.Components) {
			return fmt.Errorf("the pipeline has no component %q", component)
		}
		if asJSON {
			// Keep the fields this CLI does not know.
			var raw struct {
				Pipeline   string            `json:"pipeline"`
				Components []json.RawMessage `json:"components"`
			}
			if err := json.Unmarshal(body, &raw); err != nil {
				return fmt.Errorf("decode state response: %w", err)
			}
			raw.Components = raw.Components[i : i+1]
			return json.NewEncoder(os.Stdout).Encode(raw)
		}
		resp.Components = resp.Components[i : i+1]
	}
	return renderPipelineState(os.Stdout, name, resp)
}

// renderPipelineState prints one row per component input, then what does not
// fit a row: component state and unresolved commits.
func renderPipelineState(out io.Writer, pipeline string, resp pipelineStateResponse) error {
	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "COMPONENT\tVERSION\tINPUT\tCHECKPOINT\tLAST COMMIT RUN\tCOMMITTED AT\tCOMMIT STATE")
	for _, c := range resp.Components {
		run, at, state := "-", "-", "-"
		if l := c.LastCommit; l != nil {
			run, at = l.RunID, l.CompletedAt.UTC().Format(time.RFC3339)
		}
		if u := c.Unresolved; u != nil {
			state = u.State
		}
		inputs := make([]string, 0, len(c.Checkpoints))
		for n := range c.Checkpoints {
			inputs = append(inputs, n)
		}
		sort.Strings(inputs)
		if len(inputs) == 0 {
			fmt.Fprintf(w, "%s\t%d\t-\t-\t%s\t%s\t%s\n", c.Component, c.Version, run, at, state)
		}
		for _, n := range inputs {
			fmt.Fprintf(w, "%s\t%d\t%s\t%s\t%s\t%s\t%s\n", c.Component, c.Version, n, c.Checkpoints[n].SnapshotID, run, at, state)
		}
	}
	if err := w.Flush(); err != nil {
		return err
	}
	for _, c := range resp.Components {
		if s := string(c.State); s != "" && s != "{}" {
			if len(s) > 200 {
				s = "use --json to see it"
			}
			fmt.Fprintf(out, "\n%s state (%d bytes): %s\n", c.Component, len(c.State), s)
		}
		u := c.Unresolved
		if u == nil {
			continue
		}
		fmt.Fprintf(out, "\n%s: %s commit of run %s, prepared %s, tables %s\n",
			c.Component, u.State, u.RunID, u.PreparedAt.UTC().Format(time.RFC3339), strings.Join(u.Tables, ", "))
		if u.Reason != "" {
			fmt.Fprintf(out, "  reason: %s\n", u.Reason)
		}
		switch {
		case c.ActiveRunID != "":
			fmt.Fprintf(out, "  run %s holds the component and is not finished: wait for it or cancel it\n", c.ActiveRunID)
		case u.State == "blocked":
			fmt.Fprintf(out, "  resolve: datuplet pipeline state %s --component %s --abandon\n", pipeline, c.Component)
		default:
			fmt.Fprintf(out, "  the next run carries it out; to drop it instead: datuplet pipeline state %s --component %s --abandon\n", pipeline, c.Component)
		}
	}
	return nil
}

func dash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}
