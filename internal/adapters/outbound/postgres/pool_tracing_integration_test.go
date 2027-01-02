//go:build integration

package postgres_test

import (
	"context"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/claudioed/labor-performance/internal/adapters/outbound/analyticsstore"
	"github.com/claudioed/labor-performance/internal/adapters/outbound/postgres"
	"github.com/claudioed/labor-performance/internal/testing/pgtest"
)

func TestPoolsTraceQueriesWithoutArgumentValues(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	otel.SetTracerProvider(provider)
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })
	ctx := context.Background()
	url := pgtest.URL(t)

	oltp, err := postgres.NewPool(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer oltp.Close()
	analytics, err := analyticsstore.NewPool(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer analytics.Close()

	parentCtx, parent := provider.Tracer("test").Start(ctx, "parent")
	var got string
	if err := oltp.QueryRow(parentCtx, "SELECT $1::text", "emp-4711").Scan(&got); err != nil {
		t.Fatal(err)
	}
	if err := analytics.QueryRow(parentCtx, "SELECT $1::text", "emp-4711").Scan(&got); err != nil {
		t.Fatal(err)
	}
	parent.End()

	queries := 0
	for _, s := range rec.Ended() {
		if !strings.Contains(s.InstrumentationScope().Name, "otelpgx") {
			continue
		}
		if strings.Contains(s.Name(), "SELECT") {
			queries++
		}
		for _, a := range s.Attributes() {
			if strings.Contains(a.Value.Emit(), "4711") {
				t.Errorf("argument value on span: %s", a.Key)
			}
		}
	}
	if queries < 2 {
		t.Errorf("query spans = %d, want one per pool", queries)
	}
}
