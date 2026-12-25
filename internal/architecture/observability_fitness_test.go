package architecture

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Observability standard v2: every file that builds a slog JSON handler wraps
// it with the trace handler, and every pgxpool is traced by otelpgx.
func unwrappedLogger(src string) bool {
	return strings.Contains(src, "slog.NewJSONHandler(") && !strings.Contains(src, "telemetry.NewTraceHandler(")
}

func untracedPool(src string) bool {
	if strings.Contains(src, "pgxpool.New(") {
		return true
	}
	return strings.Contains(src, "pgxpool.NewWithConfig(") && !strings.Contains(src, "otelpgx.NewTracer()")
}

func TestLoggersCarryTraceContextAndPoolsAreTraced(t *testing.T) {
	for _, root := range []string{"../../cmd", "../../internal/adapters"} {
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			b, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			if unwrappedLogger(string(b)) {
				t.Errorf("%s: WHAT: slog JSON handler without trace ids. WHY: log lines cannot be joined to traces. FIX: wrap it in telemetry.NewTraceHandler(...)", path)
			}
			if untracedPool(string(b)) {
				t.Errorf("%s: WHAT: pgxpool without a tracer. WHY: queries are invisible in traces. FIX: set config.ConnConfig.Tracer = otelpgx.NewTracer() and use pgxpool.NewWithConfig", path)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestObservabilityDetectorsFailOnBadFixtures(t *testing.T) {
	if !unwrappedLogger(`slog.New(slog.NewJSONHandler(os.Stdout, nil))`) {
		t.Error("an unwrapped handler passed")
	}
	if !untracedPool(`pgxpool.NewWithConfig(ctx, cfg)`) || !untracedPool(`pgxpool.New(ctx, url)`) {
		t.Error("an untraced pool passed")
	}
}
