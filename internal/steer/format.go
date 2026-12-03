package steer

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/yasyf/cc-inbox/internal/inbox"
	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/store"
)

const maxBodyBytes = 2000

// FormatPrompt formats a cci record into a concise Cursor Cloud follow-up
// prompt carrying the record ID, sender, drive, kind, body, and reply hint.
func FormatPrompt(rec store.Record) string {
	var b strings.Builder
	ref := rec.Name()

	fmt.Fprintf(&b, "[cci %s", ref)
	if rec.Drive != "" {
		fmt.Fprintf(&b, " drive=%s", rec.Drive)
	}
	if rec.Kind != "" {
		fmt.Fprintf(&b, " kind=%s", rec.Kind)
	}
	if rec.Lane != "" {
		fmt.Fprintf(&b, " from=%s", rec.Lane)
	}
	if rec.ID != "" {
		fmt.Fprintf(&b, " id=%s", rec.ID)
	}
	if rec.Topic != "" {
		fmt.Fprintf(&b, " t:%s", rec.Topic)
	}
	b.WriteByte(']')

	if meta := formatMeta(rec); meta != "" {
		b.WriteByte('\n')
		b.WriteString(meta)
	}

	if text := strings.TrimSpace(rec.Text); text != "" {
		b.WriteByte('\n')
		b.WriteString(text)
	}

	if body, err := inbox.ShownBody(rec); err == nil {
		extra := strings.TrimSpace(string(body))
		if extra != "" && extra != strings.TrimSpace(rec.Text) {
			b.WriteString("\n\n")
			if len(extra) > maxBodyBytes {
				cut := truncateUTF8(extra, maxBodyBytes)
				b.WriteString(cut)
				fmt.Fprintf(&b, "\n... (+%d bytes; run `cci show %s`)", len(extra)-len(cut), ref)
			} else {
				b.WriteString(extra)
			}
		}
	}

	b.WriteString("\n\nReply: ")
	b.WriteString(replyHint(rec))
	return b.String()
}

func formatMeta(rec store.Record) string {
	parts := make([]string, 0, len(rec.Refs.PRs)+len(rec.Refs.Builds)+3)
	for _, pr := range rec.Refs.PRs {
		if pr.Repo != "" {
			parts = append(parts, fmt.Sprintf("pr:%s#%d", pr.Repo, pr.Number))
		} else {
			parts = append(parts, fmt.Sprintf("pr:#%d", pr.Number))
		}
	}
	for _, build := range rec.Refs.Builds {
		parts = append(parts, "build:"+build)
	}
	if rec.Fields.Outcome != "" {
		parts = append(parts, "outcome:"+rec.Fields.Outcome)
	}
	if rec.Fields.Commit != "" {
		c := rec.Fields.Commit
		if len(c) > 12 {
			c = c[:12]
		}
		parts = append(parts, "commit:"+c)
	}
	if rec.Refs.URL != "" {
		parts = append(parts, rec.Refs.URL)
	}
	if len(parts) == 0 {
		return ""
	}
	return "(" + strings.Join(parts, " ") + ")"
}

func replyHint(rec store.Record) string {
	args := make([]string, 0, 12)
	args = append(args, "cci", "post")
	if rec.Drive != "" {
		args = append(args, "--drive", quoteArg(rec.Drive))
	}
	args = append(args, "--kind", string(replyKind(rec.Kind)))
	ref := rec.Name()
	if ref != "" {
		args = append(args, "--re", quoteArg(ref))
		if rec.Kind.Opens() {
			args = append(args, "--resolves", quoteArg(ref))
		}
	}
	if rec.Lane != "" {
		args = append(args, "--to", quoteArg(rec.Lane))
	}
	args = append(args, `"<reply>"`)
	return strings.Join(args, " ")
}

func replyKind(k kinds.Kind) kinds.Kind {
	switch k {
	case kinds.Ask, kinds.Decide:
		return kinds.Answer
	case kinds.Hold:
		return kinds.Lift
	case kinds.Blocked:
		return kinds.Unblock
	case kinds.Blocker, kinds.Defect, kinds.Incident:
		return kinds.Done
	default:
		return kinds.Note
	}
}

func quoteArg(s string) string {
	if s == "" || strings.ContainsAny(s, " \t\n\r\"'\\") {
		return strconv.Quote(s)
	}
	return s
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && (s[cut]&0xc0) == 0x80 {
		cut--
	}
	return s[:cut]
}
