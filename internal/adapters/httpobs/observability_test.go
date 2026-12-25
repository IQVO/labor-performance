package httpobs

import (
	"bytes"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"
)

func TestUseObservabilityKeepsProbesOutAndIDsOffSpansAndLogs(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })
	var logs bytes.Buffer
	r := chi.NewRouter()
	UseObservability(r, r, "svc", slog.New(slog.NewJSONHandler(&logs, nil)))
	ok := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }
	r.Get("/healthz", ok)
	r.Get("/readyz", ok)
	r.Get("/associates/{associateId}/scorecard", ok)

	for _, path := range []string{"/healthz", "/readyz", "/associates/emp-4711/scorecard?who=emp-4711", "/associates/emp-4711/nope"} {
		r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, path, nil))
	}

	spans := rec.Ended()
	if len(spans) != 2 {
		t.Fatalf("spans = %d, want 2 (probes excluded)", len(spans))
	}
	if got := spans[0].Name(); got != "GET /associates/{associateId}/scorecard" {
		t.Errorf("span name = %q", got)
	}
	for _, s := range spans {
		if dump := fmt.Sprint(s.Name(), s.Attributes()); strings.Contains(dump, "emp-4711") {
			t.Errorf("span carries the associate id: %s", dump)
		}
	}
	if out := logs.String(); strings.Contains(out, "emp-4711") || strings.Contains(out, "healthz") || strings.Count(out, "http request") != 2 {
		t.Errorf("unexpected request log: %s", out)
	}
}
