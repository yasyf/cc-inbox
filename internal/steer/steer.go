// Package steer automatically wakes and steers Cursor Cloud agents (bc-*
// sessions) when addressed cci records are posted or synced to a node with
// CURSOR_API_KEY configured.
package steer

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/yasyf/cc-inbox/cursorcloud"
	"github.com/yasyf/cc-inbox/internal/store"
)

const (
	// APIKeyEnv names the Cursor Cloud API key environment variable.
	APIKeyEnv = "CURSOR_API_KEY" //nolint:gosec // G101: environment variable name, not a credential.
	// BaseURLEnv optionally overrides the Cursor Cloud API base URL.
	BaseURLEnv = "CURSOR_API_BASE_URL"
	// AutoSteerEnv optionally disables auto-steer when set to 0/false/no/off.
	AutoSteerEnv = "CCI_CURSOR_AUTO_STEER"
	// DeliveryEnv optionally selects the Cursor Cloud delivery mode ("steer" or "queued").
	DeliveryEnv = "CCI_CURSOR_STEER_DELIVERY"

	// DefaultMaxAge suppresses steering for records older than this during sync/catch-up.
	DefaultMaxAge = 15 * time.Minute
	// DefaultMaxAttempts caps total steer attempts per (record, agent) across transient failures.
	DefaultMaxAttempts = 3
	// DefaultRequestTimeout bounds a single Cursor Cloud steer API request.
	DefaultRequestTimeout = 10 * time.Second
	// DefaultPollInterval is the fallback poll cadence when ChangeVersion waits.
	DefaultPollInterval = time.Second
	// DefaultRetryBase is the initial backoff before retrying a transient steer failure.
	DefaultRetryBase = 5 * time.Second
)

// Config configures automatic Cursor Cloud steering.
type Config struct {
	APIKey         string
	BaseURL        string
	Delivery       string
	Disabled       bool
	HTTP           *http.Client
	MaxAge         time.Duration
	MaxAttempts    int
	RequestTimeout time.Duration
	PollInterval   time.Duration
	RetryBase      time.Duration
}

// ConfigFromEnv builds a Config from an environment lookup function.
func ConfigFromEnv(lookup func(string) string) Config {
	if lookup == nil {
		return Config{}
	}
	return Config{
		APIKey:   strings.TrimSpace(lookup(APIKeyEnv)),
		BaseURL:  strings.TrimSpace(lookup(BaseURLEnv)),
		Delivery: strings.TrimSpace(lookup(DeliveryEnv)),
		Disabled: isDisabled(lookup(AutoSteerEnv)),
	}
}

// Enabled reports whether auto-steer has an API key and is not disabled.
func (c Config) Enabled() bool {
	return !c.Disabled && strings.TrimSpace(c.APIKey) != ""
}

func (c Config) deliveryMode() string {
	switch strings.ToLower(strings.TrimSpace(c.Delivery)) {
	case cursorcloud.DeliveryQueued:
		return cursorcloud.DeliveryQueued
	default:
		return cursorcloud.DeliverySteer
	}
}

func (c Config) maxAge() time.Duration {
	if c.MaxAge > 0 {
		return c.MaxAge
	}
	return DefaultMaxAge
}

func (c Config) maxAttempts() int {
	if c.MaxAttempts > 0 {
		return c.MaxAttempts
	}
	return DefaultMaxAttempts
}

func (c Config) requestTimeout() time.Duration {
	if c.RequestTimeout > 0 {
		return c.RequestTimeout
	}
	return DefaultRequestTimeout
}

func (c Config) pollInterval() time.Duration {
	if c.PollInterval > 0 {
		return c.PollInterval
	}
	return DefaultPollInterval
}

func (c Config) retryBase() time.Duration {
	if c.RetryBase > 0 {
		return c.RetryBase
	}
	return DefaultRetryBase
}

func (c Config) client() cursorcloud.Client {
	return cursorcloud.Client{
		APIKey:  strings.TrimSpace(c.APIKey),
		BaseURL: strings.TrimSpace(c.BaseURL),
		HTTP:    c.HTTP,
	}
}

// DeliverySummary counts outcomes from delivering steers for a batch of records.
type DeliverySummary struct {
	Steered   int
	Skipped   int
	Retryable int
	Failed    int
}

// DeliverRecords resolves bc-* targets for each record and steers each target
// at most once using the persistent ledger under st.HomeDir(). Errors from the
// Cursor Cloud API are logged and counted without failing the caller.
func DeliverRecords(ctx context.Context, st *store.Store, records []store.Record, selfSession string, cfg Config) DeliverySummary {
	var sum DeliverySummary
	if !cfg.Enabled() || len(records) == 0 || st == nil {
		return sum
	}
	led := newLedger(st.HomeDir())
	for _, rec := range records {
		part := deliverOne(ctx, st, led, rec, selfSession, cfg)
		sum.Steered += part.Steered
		sum.Skipped += part.Skipped
		sum.Retryable += part.Retryable
		sum.Failed += part.Failed
	}
	return sum
}

func deliverOne(ctx context.Context, st *store.Store, led *ledger, rec store.Record, selfSession string, cfg Config) DeliverySummary {
	var sum DeliverySummary
	targets, err := ResolveTargets(ctx, st, rec, selfSession)
	if err != nil {
		slog.Warn("cursor auto-steer target resolution failed", "record", rec.Name(), "drive", rec.Drive, "err", err)
		return sum
	}
	if len(targets) == 0 {
		return sum
	}
	if rec.Num == "" && rec.Seq > 0 {
		if num, err := st.Number(ctx, rec); err == nil {
			rec.Num = num
		}
	}
	prompt := FormatPrompt(rec)
	client := cfg.client()
	delivery := cfg.deliveryMode()
	now := st.Now()
	for _, agentID := range targets {
		key := dedupKey(st.Self(), rec, agentID)
		claimed, err := led.claim(key, now, cfg.maxAttempts())
		if err != nil {
			slog.Warn("cursor auto-steer ledger claim failed", "record", rec.Name(), "agent", agentID, "err", err)
			sum.Retryable++
			continue
		}
		if !claimed {
			sum.Skipped++
			continue
		}
		reqCtx, cancel := context.WithTimeout(ctx, cfg.requestTimeout())
		_, err = client.Deliver(reqCtx, agentID, prompt, delivery)
		cancel()
		doneAt := st.Now()
		if err == nil {
			sum.Steered++
			if saveErr := led.complete(key, doneAt, statusSent); saveErr != nil {
				slog.Warn("cursor auto-steer ledger mark sent failed", "record", rec.Name(), "agent", agentID, "err", saveErr)
			}
			continue
		}
		if isPermanentAPIError(err) {
			sum.Failed++
			slog.Warn("cursor auto-steer rejected permanently", "record", rec.Name(), "agent", agentID, "err", err)
			if saveErr := led.complete(key, doneAt, statusFailed); saveErr != nil {
				slog.Warn("cursor auto-steer ledger mark failed failed", "record", rec.Name(), "agent", agentID, "err", saveErr)
			}
			continue
		}
		sum.Retryable++
		slog.Warn("cursor auto-steer failed transiently", "record", rec.Name(), "agent", agentID, "err", err)
		if saveErr := led.complete(key, doneAt, statusRetry); saveErr != nil {
			slog.Warn("cursor auto-steer ledger mark retry failed", "record", rec.Name(), "agent", agentID, "err", saveErr)
		}
	}
	return sum
}

func dedupKey(selfNode string, rec store.Record, agentID string) string {
	origin := cmp.Or(rec.Origin, selfNode)
	seq := rec.OriginSeq
	if seq == 0 {
		seq = rec.Seq
	}
	return fmt.Sprintf("%s:%d|%s", origin, seq, agentID)
}

// IsCloudAgentID reports whether s looks like a Cursor Cloud agent ID (bc-...).
func IsCloudAgentID(s string) bool {
	rest, ok := strings.CutPrefix(s, "bc-")
	if !ok || rest == "" {
		return false
	}
	for i := range len(rest) {
		ch := rest[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-' || ch == '_' {
			continue
		}
		return false
	}
	return true
}

// IsFullCloudAgentID reports whether s is a canonical Cursor Cloud agent ID
// formed as "bc-" followed by a canonical lowercase UUID.
func IsFullCloudAgentID(s string) bool {
	rest, ok := strings.CutPrefix(s, "bc-")
	if !ok {
		return false
	}
	id, err := uuid.Parse(rest)
	return err == nil && id.String() == rest
}

func isPermanentAPIError(err error) bool {
	var apiErr *cursorcloud.APIError
	if !errors.As(err, &apiErr) {
		return false
	}
	return apiErr.StatusCode >= 400 && apiErr.StatusCode < 500 && apiErr.StatusCode != http.StatusTooManyRequests && apiErr.StatusCode != http.StatusRequestTimeout
}

func isDisabled(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "0", "false", "no", "off":
		return true
	default:
		return false
	}
}
