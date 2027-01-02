package postgres

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"testing"
)

// leakyErr carries values the way a Postgres or HTTP client error does.
func leakyErr() error {
	return fmt.Errorf("load: %w", &url.Error{Op: "Get", URL: "http://upstream/x?token=SECRET-QUERY", Err: errors.New(`bad value "SECRET-VALUE"`)})
}

func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	buf := &bytes.Buffer{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return buf
}

func assertRedacted(t *testing.T, logs *bytes.Buffer) {
	t.Helper()
	if logs.Len() == 0 || strings.Contains(logs.String(), "SECRET") {
		t.Fatalf("expected a redacted log line, got %q", logs.String())
	}
}

func TestRelayAndSweeperLogsAreRedacted(t *testing.T) {
	logs := captureLogs(t)
	relay := &OutboxRelay{logger: slog.Default(), maxAttempts: 1}
	relay.logCapReached(context.Background(), pendingOutboxRow{}, 1, leakyErr())
	assertRedacted(t, logs)
	logs.Reset()
	slog.Error("housekeeping sweep failed", "error", sanitizeErr(leakyErr()))
	assertRedacted(t, logs)
}
