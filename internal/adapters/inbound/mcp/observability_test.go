package mcp

import (
	"context"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"
)

func TestEveryToolCallHasOneSpanWithFixedErrorText(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })
	cs, _ := metricsSession(t, nil)
	ctx := context.Background()

	_, _ = cs.CallTool(ctx, &sdk.CallToolParams{Name: "get_labor_standard", Arguments: map[string]any{"taskType": "emp-4711"}})
	_, _ = cs.CallTool(ctx, &sdk.CallToolParams{Name: "emp-4711", Arguments: map[string]any{}})

	want := []struct{ name, status string }{
		{"mcp.tool get_labor_standard", "tool call failed"},
		{"mcp.tool unknown", "tool call denied"},
	}
	spans := rec.Ended()
	if len(spans) != len(want) {
		t.Fatalf("spans = %d, want %d", len(spans), len(want))
	}
	for i, w := range want {
		if s := spans[i]; s.Name() != w.name || s.Status().Code != codes.Error || s.Status().Description != w.status {
			t.Errorf("span %d = %s %+v", i, s.Name(), s.Status())
		}
	}
}
