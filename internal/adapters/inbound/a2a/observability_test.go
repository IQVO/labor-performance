package a2a

import (
	"fmt"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"
)

func TestSkillSpansCarryNoClientText(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })
	w := newWire(t, seededHarness(t).deps)

	w.skill(t, "emp-4711", nil)
	w.skill(t, skillAssociateScorecard, map[string]any{"associateId": "emp-4711"})

	var dump strings.Builder
	var names []string
	for _, s := range rec.Ended() {
		if strings.HasPrefix(s.Name(), "a2a.skill") {
			names = append(names, s.Name())
			fmt.Fprint(&dump, s.Attributes(), s.Status(), s.Events())
		}
	}
	if fmt.Sprint(names) != "[a2a.skill unknown a2a.skill associate_scorecard]" {
		t.Errorf("span names = %v", names)
	}
	if strings.Contains(dump.String(), "4711") {
		t.Errorf("client text on the span: %s", dump.String())
	}
}
