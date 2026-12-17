package cli

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	mcp "github.com/yasyf/cc-interact/channel"

	"github.com/yasyf/cc-inbox/internal/inbox"
	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/render"
	"github.com/yasyf/cc-inbox/internal/store"
)

const (
	readBudget      = 6000
	inboxBudget     = 4000
	digestBudget    = 3000
	findBudget      = 4000
	findLimit       = 20
	findWidth       = 240
	broadcastWidth  = 160
	jsonPerLineByte = 2
	inboxFirstRead  = "2h"
)

func channelTools() []mcp.Tool {
	entries := sharedToolCatalog()
	out := make([]mcp.Tool, len(entries))
	for i, e := range entries {
		out[i] = e.tool
	}
	return out
}

type words []string

func (w *words) UnmarshalJSON(b []byte) error {
	var raw []json.RawMessage
	if err := json.Unmarshal(b, &raw); err != nil {
		var one json.RawMessage
		if json.Unmarshal(b, &one) != nil {
			return err
		}
		raw = []json.RawMessage{one}
	}
	for _, r := range raw {
		*w = append(*w, word(r))
	}
	return nil
}

func word(r json.RawMessage) string {
	var s string
	if json.Unmarshal(r, &s) == nil {
		return s
	}
	return string(r)
}

type toolRecord map[string]json.RawMessage

func (r toolRecord) args(lane, drive string) ([]string, string, error) {
	var body string
	if raw, ok := r["body"]; ok {
		body = word(raw)
	}
	args := []string{"post", "--kind=" + r.text("kind")}
	if l := cmp.Or(r.text("lane"), lane); l != "" {
		args = append(args, "--lane="+l)
	}
	if d := cmp.Or(r.text("drive"), drive); d != "" {
		args = append(args, "--drive="+d)
	}
	flags := newPostCmd().Flags()
	for _, key := range slices.Sorted(maps.Keys(r)) {
		switch key {
		case "lane", "kind", "drive", "body", "records":
			continue
		}
		name := flagOf(key)
		if flags.Lookup(name) == nil || name == batchFlag {
			return nil, "", fmt.Errorf("post: no field %s", key)
		}
		flagArgs, err := flagValues(name, r[key])
		if err != nil {
			return nil, "", fmt.Errorf("post: %s: %w", key, err)
		}
		args = append(args, flagArgs...)
	}
	if body != "" {
		return append(args, "--path=-"), body, nil
	}
	return args, "", nil
}

func (r toolRecord) text(key string) string {
	if raw, ok := r[key]; ok {
		return word(raw)
	}
	return ""
}

func flagOf(key string) string {
	if key == "attrs" {
		return "attr"
	}
	return strings.ReplaceAll(key, "_", "-")
}

func flagValues(name string, raw json.RawMessage) ([]string, error) {
	var on bool
	if json.Unmarshal(raw, &on) == nil {
		if on {
			return []string{"--" + name}, nil
		}
		return nil, nil
	}
	var pairs map[string]string
	if json.Unmarshal(raw, &pairs) == nil && pairs != nil {
		out := make([]string, 0, len(pairs))
		for _, k := range slices.Sorted(maps.Keys(pairs)) {
			out = append(out, "--"+name+"="+k+"="+pairs[k])
		}
		return out, nil
	}
	var values words
	if err := json.Unmarshal(raw, &values); err != nil {
		return nil, err
	}
	out := make([]string, 0, len(values))
	for _, v := range values {
		out = append(out, "--"+name+"="+v)
	}
	return out, nil
}

func runCCI(ctx context.Context, stdin string, args ...string) (string, string, error) {
	var out, errOut bytes.Buffer
	root := NewRootCmd() //nolint:contextcheck // the tree takes ctx from ExecuteContext below, which contextcheck cannot follow.
	root.SetArgs(args)
	root.SetIn(strings.NewReader(stdin))
	root.SetOut(&out)
	root.SetErr(&errOut)
	err := root.ExecuteContext(ctx)
	return out.String(), errOut.String(), err
}

func failed(stdout, stderr string, err error) (string, bool) {
	return strings.TrimSpace(stdout + stderr + "\ncci: " + err.Error()), true
}

func decode[T any](raw json.RawMessage) (T, string, bool) {
	var in T
	if err := json.Unmarshal(raw, &in); err != nil {
		return in, "decode arguments: " + err.Error(), false
	}
	return in, "", true
}

func schema(required []string, props map[string]any) map[string]any {
	out := map[string]any{"type": "object", "properties": props}
	if len(required) > 0 {
		out["required"] = required
	}
	return out
}

func prop(typ, desc string) map[string]any {
	return map[string]any{"type": typ, "description": desc}
}

func list(desc string) map[string]any {
	return map[string]any{"type": "array", "items": map[string]any{"type": []string{"string", "integer"}}, "description": desc}
}

var (
	boundLaneProp = prop("string", "your lane (default: window's)")
	driveProp     = prop("string", "drive (default: session's)")
)

func recordProps() map[string]any {
	return map[string]any{
		"kind":     prop("string", "record kind, any case"),
		"text":     prop("string", "the record line; over 400 chars the rest moves to the body"),
		"body":     prop("string", "full body of any length, read back with read"),
		"path":     prop("string", "absolute path of a file to attach as the body"),
		"to":       list("addressed lanes, as lane or lane@drive"),
		"re":       map[string]any{"type": []string{"string", "integer"}, "description": "seq this answers, or an alias: t:<topic>, ccn:<id>, card:<id>, pr#N, last:<kind>[:<lane>]"},
		"resolves": list("seqs or aliases this closes"),
		"pr":       list("pull requests: N, owner/repo#N or URL"),
		"topic":    prop("string", "pairing key"),
		"attrs":    map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "string"}},
		"id":       prop("string", "idempotency key; a repost returns the stored record"),
		"ccn":      prop("string", "cc-notes id"),
		"build":    list("build URLs or ids"),
		"lane_ref": list("lanes this record is about"),
		"url":      prop("string", "any other URL"),
		"outcome":  prop("string", "passed, failed, pending, cancelled"),
		"commit":   prop("string", "full commit sha"),
		"head":     list("on a head record, <pr>=<sha> or <pr>=<was>..<sha>"),
	}
}

func postTool() mcp.Tool {
	items := recordProps()
	for _, field := range items {
		delete(field.(map[string]any), "description")
	}
	props := recordProps()
	props["lane"] = boundLaneProp
	props["drive"] = driveProp
	props["records"] = map[string]any{"type": "array", "items": map[string]any{"type": "object", "properties": items}, "description": "several records, stored all or none; a field beside the list fills in each record lacking it"}
	return mcp.Tool{
		Name:        "post",
		Description: "Post one record, or several with records. cci stamps the time; no shell quoting. Returns the new seqs.",
		InputSchema: schema(nil, props),
		Handler: func(ctx context.Context, raw json.RawMessage, _ func(string)) (string, bool) {
			in, msg, ok := decode[toolRecord](raw)
			if !ok {
				return msg, true
			}
			if err := unadvertised(in, props); err != nil {
				return err.Error(), true
			}
			listed, ok := in["records"]
			if !ok {
				if in["kind"] == nil {
					return "post: give kind and text, or records", true
				}
				args, stdin, err := in.args("", "") //nolint:contextcheck // args only reads the post command's flag table.
				if err != nil {
					return err.Error(), true
				}
				return posted(runCCI(ctx, stdin, args...))
			}
			var records []toolRecord
			if err := json.Unmarshal(listed, &records); err != nil {
				return "decode records: " + err.Error(), true
			}
			if records == nil {
				return "decode records: expected JSON array", true
			}
			for i, r := range records {
				if r == nil {
					return fmt.Sprintf("records[%d]: expected JSON object", i), true
				}
				if err := unadvertised(r, items); err != nil {
					return fmt.Sprintf("records[%d]: %s", i, err), true
				}
				if err := r.fill(in, i+1); err != nil {
					return fmt.Sprintf("records[%d]: %s", i, err), true
				}
			}
			batch, err := json.Marshal(records)
			if err != nil {
				return err.Error(), true
			}
			args := appendDrive([]string{"post", "--" + batchFlag + "=-"}, in.text("drive"))
			if lane := in.text("lane"); lane != "" {
				args = append(args, "--lane="+lane)
			}
			return posted(runCCI(ctx, string(batch), args...))
		},
	}
}

func (r toolRecord) fill(from toolRecord, n int) error {
	for key, value := range from {
		own, set := r[key]
		switch {
		case key == "lane", key == "drive", key == "records":
		case key == "id" && !set:
			id, err := json.Marshal(fmt.Sprintf("%s#%d", word(value), n))
			if err != nil {
				return err
			}
			r[key] = id
		case !set:
			r[key] = value
		case key == "attrs":
			var listed, mine map[string]string
			if err := json.Unmarshal(value, &listed); err != nil {
				return fmt.Errorf("attrs: %w", err)
			}
			if err := json.Unmarshal(own, &mine); err != nil {
				return fmt.Errorf("attrs: %w", err)
			}
			attrs := map[string]string{}
			maps.Copy(attrs, listed)
			maps.Copy(attrs, mine)
			merged, err := json.Marshal(attrs)
			if err != nil {
				return err
			}
			r[key] = merged
		}
	}
	return nil
}

func posted(out, errOut string, err error) (string, bool) {
	if err != nil {
		return failed(out, errOut, err)
	}
	seqs := strings.Split(strings.TrimSpace(out), "\n")
	for i, seq := range seqs {
		seqs[i] = strings.TrimPrefix(seq, "#")
	}
	lines := append([]string{strings.Join(seqs, " ")}, unreadWarnings(errOut)...)
	lines = append(lines, bindHints(errOut)...)
	return strings.Join(lines, "\n"), false
}

func bindHints(errOut string) []string {
	var out []string
	seen := map[string]bool{}
	for line := range strings.SplitSeq(errOut, "\n") {
		if !strings.HasPrefix(line, bindHintPrefix) || seen[line] {
			continue
		}
		seen[line] = true
		out = append(out, "hint: "+strings.TrimPrefix(line, "cci: "))
	}
	return out
}

func unreadWarnings(errOut string) []string {
	var out []string
	seen := map[string]bool{}
	for line := range strings.SplitSeq(errOut, "\n") {
		body, ok := strings.CutPrefix(line, unreadNoticePrefix)
		if !ok {
			continue
		}
		trimmed, ok := strings.CutSuffix(body, unreadNoticeTail)
		if !ok {
			continue
		}
		target, after, ok := strings.Cut(trimmed, unreadNoticeMarker)
		if !ok || target == "" {
			continue
		}
		key, _, ok := strings.Cut(after, ", ")
		if !ok {
			continue
		}
		if lane, drive, ok := strings.Cut(key, " on drive "); !ok || lane == "" || drive == "" {
			continue
		}
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, "warning: "+strings.TrimPrefix(line, "cci: "))
	}
	return out
}

func unadvertised(r toolRecord, fields map[string]any) error {
	for _, key := range slices.Sorted(maps.Keys(r)) {
		if _, ok := fields[key]; !ok {
			return fmt.Errorf("post: no field %s", key)
		}
	}
	return nil
}

func readTool() mcp.Tool {
	return mcp.Tool{
		Name:        "read",
		Description: "Read records by seq, each once: its line, then the rest of its body, within budget bytes split across seqs.",
		InputSchema: schema([]string{"seqs"}, map[string]any{
			"seqs":   list("seqs to read"),
			"budget": prop("integer", "body bytes in all (default 6000)"),
		}),
		Handler: func(ctx context.Context, raw json.RawMessage, _ func(string)) (string, bool) {
			in, msg, ok := decode[struct {
				Seqs   words `json:"seqs"`
				Budget int   `json:"budget"`
			}](raw)
			if !ok {
				return msg, true
			}
			if len(in.Seqs) == 0 {
				return "read: give seqs", true
			}
			out, errOut, err := runCCI(ctx, "", withOperands([]string{"show", "--json"}, in.Seqs...)...)
			if err != nil {
				return failed(out, errOut, err)
			}
			records, err := wireRecords(out)
			if err != nil {
				return err.Error(), true
			}
			budget := min(cmp.Or(in.Budget, readBudget), maxReadBudget)
			share := max(budget/len(records), 1)
			var b strings.Builder
			w := render.Wire{Now: time.Now()}
			for _, r := range records {
				if err := ctx.Err(); err != nil {
					return err.Error(), true
				}
				b.WriteString(w.Line(r, 0) + "\n")
				if r.Refs.Path == "" {
					continue
				}
				prefix, total, err := readRegularPrefix(ctx, r.Refs.Path, int64(len(r.Text))+int64(share)+2)
				if err != nil {
					if ctx.Err() != nil {
						return err.Error(), true
					}
					fmt.Fprintf(&b, "body: %v\n", err)
					continue
				}
				body := inbox.BodyAfterText(prefix, r.Text)
				fullLen := total - int64(len(prefix)) + int64(len(body))
				if fullLen > int64(share) {
					cutAt := min(len(body), share)
					body = fmt.Appendf(body[:cutAt:cutAt], "\n... cut %d bytes; read seqs [%d] budget %d returns it whole", fullLen-int64(cutAt), r.Seq, fullLen+1)
				}
				if len(body) > 0 {
					b.Write(bytes.TrimRight(body, "\n"))
					b.WriteByte('\n')
				}
			}
			return strings.TrimSpace(b.String()), false
		},
	}
}

func inboxTool() mcp.Tool {
	return mcp.Tool{
		Name:        "inbox",
		Description: "Records new since your last inbox call, the first covering two hours: addressed to you whole, subscribed broadcasts cut to 160 chars.",
		InputSchema: schema(nil, map[string]any{
			"lane":   boundLaneProp,
			"drive":  driveProp,
			"budget": prop("integer", "bytes (default 4000)"),
			"kinds":  list("only these kinds of broadcasts"),
			"mute":   list("never these kinds"),
		}),
		Handler: func(ctx context.Context, raw json.RawMessage, _ func(string)) (string, bool) {
			in, msg, ok := decode[struct {
				Lane   string `json:"lane"`
				Drive  string `json:"drive"`
				Budget int    `json:"budget"`
				Kinds  words  `json:"kinds"`
				Mute   words  `json:"mute"`
			}](raw)
			if !ok {
				return msg, true
			}
			st, release, err := hookStore(ctx)
			if err != nil {
				return err.Error(), true
			}
			defer release()
			lane := in.Lane
			if lane == "" {
				if lane, err = threadLane(ctx, st); err != nil {
					return err.Error(), true
				}
			}
			drive, _, err := resolveDriveHints(ctx, st, in.Drive, driveHints{targets: []string{lane}})
			if err != nil {
				return err.Error(), true
			}
			cursor := store.InboxCursor(lane)
			since := inboxFirstRead
			if seq, ok, err := st.Cursor(ctx, cursor, drive); err != nil {
				return err.Error(), true
			} else if ok {
				since = strconv.FormatInt(seq, 10)
			}
			args := []string{"tail", "--json", "--drive=" + drive, "--reader=" + lane, "--since=" + since, "--budget=" + strconv.Itoa(jsonPerLineByte*cmp.Or(in.Budget, inboxBudget))}
			args = appendEach(args, "--kind", in.Kinds)
			args = appendEach(args, "--mute-kinds", in.Mute)
			text, last, isErr := renderWire(ctx, lane, broadcastWidth, args)
			if isErr || last == 0 {
				return text, isErr
			}
			if err := st.MoveCursor(ctx, cursor, drive, last); err != nil {
				return err.Error(), true
			}
			return text, false
		},
	}
}

func findTool() mcp.Tool {
	return mcp.Tool{
		Name:        "find",
		Description: "Search records newest first by pattern and filters; prs answers many pull requests in one call.",
		InputSchema: schema(nil, map[string]any{
			"pattern": prop("string", "regular expression over the whole printed line, t:<topic> included (default: any)"),
			"kinds":   list("only these kinds"),
			"lanes":   list("only these writers"),
			"to":      prop("string", "only records addressed to this lane"),
			"prs":     list("only records about these pull requests, each answered apart"),
			"since":   prop("string", "seq, duration (2h, 5d, 1w), clock time or date"),
			"limit":   prop("integer", "matches per query (default 20)"),
			"width":   prop("integer", "chars per line (default 240)"),
			"budget":  prop("integer", "bytes per query (default 4000)"),
			"drive":   driveProp,
		}),
		Handler: func(ctx context.Context, raw json.RawMessage, _ func(string)) (string, bool) {
			in, msg, ok := decode[struct {
				Pattern string `json:"pattern"`
				Kinds   words  `json:"kinds"`
				Lanes   words  `json:"lanes"`
				To      string `json:"to"`
				PRs     words  `json:"prs"`
				Since   string `json:"since"`
				Limit   int    `json:"limit"`
				Width   int    `json:"width"`
				Budget  int    `json:"budget"`
				Drive   string `json:"drive"`
			}](raw)
			if !ok {
				return msg, true
			}
			args := []string{"grep", "--json", "--budget=" + strconv.Itoa(jsonPerLineByte*cmp.Or(in.Budget, findBudget)), "--limit=" + strconv.Itoa(cmp.Or(in.Limit, findLimit))}
			args = appendDrive(args, in.Drive)
			args = appendEach(args, "--kind", in.Kinds)
			args = appendEach(args, "--lane", in.Lanes)
			if in.To != "" {
				args = append(args, "--to="+in.To)
			}
			if in.Since != "" {
				args = append(args, "--since="+in.Since)
			}
			pattern := cmp.Or(in.Pattern, ".")
			width := cmp.Or(in.Width, findWidth)
			if len(in.PRs) == 0 {
				text, _, isErr := renderWire(ctx, "", width, withOperands(args, pattern))
				return text, isErr
			}
			var b strings.Builder
			for _, pr := range in.PRs {
				text, _, isErr := renderWire(ctx, "", width, withOperands(append(slices.Clone(args), "--pr="+pr), pattern))
				if isErr {
					return text, true
				}
				fmt.Fprintf(&b, "pr %s\n%s\n", pr, text)
			}
			return strings.TrimSpace(b.String()), false
		},
	}
}

func closeTool() mcp.Tool {
	return mcp.Tool{
		Name:        "close",
		Description: "One record that closes every seq given, addressed to their writers unless to says otherwise.",
		InputSchema: schema([]string{"seqs", "how", "text"}, map[string]any{
			"lane":  boundLaneProp,
			"seqs":  list("seqs to close"),
			"how":   map[string]any{"type": "string", "enum": []string{"answer", "withdraw", "lift", "go", "unblock", "fix-live"}},
			"text":  prop("string", "the closing line"),
			"to":    list("addressed lanes (default: the closed records' writers)"),
			"drive": driveProp,
		}),
		Handler: func(ctx context.Context, raw json.RawMessage, _ func(string)) (string, bool) {
			in, msg, ok := decode[struct {
				Lane  string `json:"lane"`
				Seqs  words  `json:"seqs"`
				How   string `json:"how"`
				Text  string `json:"text"`
				To    words  `json:"to"`
				Drive string `json:"drive"`
			}](raw)
			if !ok {
				return msg, true
			}
			lane := in.Lane
			if lane == "" {
				st, release, err := hookStore(ctx)
				if err != nil {
					return err.Error(), true
				}
				lane, err = threadLane(ctx, st)
				release()
				if err != nil {
					return err.Error(), true
				}
			}
			to := in.To
			if len(to) == 0 {
				st, release, err := hookStore(ctx)
				if err != nil {
					return err.Error(), true
				}
				to, err = closedWriters(ctx, st, in.Drive, lane, kinds.Kind(in.How), in.Seqs)
				release()
				if err != nil {
					return err.Error(), true
				}
			}
			args := []string{"post", "--lane=" + lane, "--kind=" + in.How, "--resolves=" + strings.Join(in.Seqs, ",")}
			if in.Drive != "" {
				args = append(args, "--drive="+in.Drive)
			}
			for _, lane := range to {
				args = append(args, "--to="+lane)
			}
			if in.Text != "" {
				args = append(args, "--text="+in.Text)
			}
			return posted(runCCI(ctx, "", args...))
		},
	}
}

func closedWriters(ctx context.Context, st *store.Store, drive, lane string, kind kinds.Kind, refs []string) ([]string, error) {
	drive, _, err := resolveDriveHints(ctx, st, drive, driveHints{refs: refs, targets: []string{lane}})
	if err != nil {
		return nil, err
	}
	seqs, err := resolveAll(ctx, st, drive, refs, true, map[int64]string{})
	if err != nil {
		return nil, err
	}
	var to []string
	for _, seq := range seqs {
		writer, err := replyTo(ctx, st, store.Record{Re: seq, Lane: lane, Drive: drive, Kind: kind})
		if err != nil {
			return nil, err
		}
		for _, t := range writer {
			if !slices.Contains(to, t) {
				to = append(to, t)
			}
		}
	}
	return to, nil
}

func whoTool() mcp.Tool {
	return mcp.Tool{
		Name:        "who",
		Description: "Live sessions and lanes of this window's drive, one line each, narrowed by lane or pull request.",
		InputSchema: schema(nil, map[string]any{
			"lane":  prop("string", "sessions bound as this lane"),
			"pr":    prop("string", "sessions with a claim on this pull request"),
			"drive": driveProp,
		}),
		Handler: func(ctx context.Context, raw json.RawMessage, _ func(string)) (string, bool) {
			in, msg, ok := decode[struct {
				Lane  string `json:"lane"`
				PR    string `json:"pr"`
				Drive string `json:"drive"`
			}](raw)
			if !ok {
				return msg, true
			}
			drive := in.Drive
			if drive == "" {
				st, release, err := hookStore(ctx)
				if err != nil {
					return err.Error(), true
				}
				drive, _, err = knownDrive(ctx, st, "")
				release()
				if err != nil {
					return err.Error(), true
				}
			}
			args := appendDrive([]string{"who"}, drive)
			if in.Lane != "" {
				args = append(args, "--lane="+in.Lane)
			}
			if in.PR != "" {
				args = append(args, "--pr="+in.PR)
			}
			return passthrough(ctx, args)
		},
	}
}

func digestTool() mcp.Tool {
	return mcp.Tool{
		Name:        "digest",
		Description: "One screen of the drive: counts, open asks, blockers, holds, incidents, the latest line per lane.",
		InputSchema: schema(nil, map[string]any{
			"since":  prop("string", "seq, duration (2h, 5d, 1w), clock time or date (default 24h)"),
			"budget": prop("integer", "bytes (default 3000)"),
			"drive":  driveProp,
		}),
		Handler: func(ctx context.Context, raw json.RawMessage, _ func(string)) (string, bool) {
			in, msg, ok := decode[struct {
				Since  string `json:"since"`
				Budget int    `json:"budget"`
				Drive  string `json:"drive"`
			}](raw)
			if !ok {
				return msg, true
			}
			args := appendDrive([]string{"digest", "--budget=" + strconv.Itoa(cmp.Or(in.Budget, digestBudget))}, in.Drive)
			if in.Since != "" {
				args = append(args, "--since="+in.Since)
			}
			return passthrough(ctx, args)
		},
	}
}

func appendDrive(args []string, drive string) []string {
	if drive == "" {
		return args
	}
	return append(args, "--drive="+drive)
}

func appendEach(args []string, flag string, values []string) []string {
	for _, v := range values {
		args = append(args, flag+"="+v)
	}
	return args
}

func withOperands(args []string, operands ...string) []string {
	return append(append(args, "--"), operands...)
}

func passthrough(ctx context.Context, args []string) (string, bool) {
	out, errOut, err := runCCI(ctx, "", args...)
	if err != nil {
		return failed(out, errOut, err)
	}
	return strings.TrimSpace(out + errOut), false
}

func renderWire(ctx context.Context, reader string, width int, args []string) (string, int64, bool) {
	out, errOut, err := runCCI(ctx, "", args...)
	if err != nil {
		text, isErr := failed(out, errOut, err)
		return text, 0, isErr
	}
	records, err := wireRecords(out)
	if err != nil {
		return err.Error(), 0, true
	}
	var last int64
	var b strings.Builder
	w := render.Wire{Now: time.Now()}
	for _, r := range records {
		clip := width
		if reader != "" && slices.Contains(r.To, reader) {
			clip = 0
		}
		if reader != "" {
			r.To = nil
		}
		b.WriteString(w.Line(r, clip) + "\n")
		last = max(last, r.Seq)
	}
	for _, note := range strings.Split(strings.TrimSpace(errOut), "\n") {
		if strings.HasPrefix(note, "...") {
			b.WriteString(note + "\n")
		}
	}
	if b.Len() == 0 {
		return "none", last, false
	}
	return strings.TrimSpace(b.String()), last, false
}

func wireRecords(out string) ([]store.Record, error) {
	var records []store.Record
	for _, line := range strings.Split(out, "\n") {
		if !strings.HasPrefix(line, "{") {
			continue
		}
		var r store.Record
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			return nil, fmt.Errorf("decode record: %w", err)
		}
		records = append(records, r)
	}
	return records, nil
}
