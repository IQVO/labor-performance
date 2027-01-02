package kafka

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/claudioed/labor-performance/internal/adapters/kafka/cloudevents"
)

func recordSpans(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })
	return rec
}

func dumpSpans(spans []sdktrace.ReadOnlySpan) string {
	var b strings.Builder
	for _, s := range spans {
		fmt.Fprint(&b, s.Name(), s.Attributes(), s.Status(), s.Events())
	}
	return b.String()
}

var poisonData = map[string]any{"task_id": "t-1", "associate_id": "emp-4711", "duration_seconds": "emp-4711", "actual_seconds": "emp-4711"}

func TestUndecodableTaskCompletedNeverQuotesThePayload(t *testing.T) {
	evt := taskCompletedEvent(t, "evt-1", "t-1", poisonData)

	err := newFixture().consumer.handleFulfillmentEvent(context.Background(), evt)

	if err == nil || strings.Contains(err.Error(), "4711") || !strings.Contains(err.Error(), "duration_seconds") {
		t.Fatalf("error = %v, want the failing field and no payload", err)
	}
}

func TestAnalyticsDecodeFailureKeepsPayloadOffLogsAndSpan(t *testing.T) {
	rec := recordSpans(t)
	var logs bytes.Buffer
	c := &AnalyticsConsumer{Logger: slog.New(slog.NewJSONHandler(&logs, nil))}
	raw := rawCloudEvent(t, "evt-1", cloudevents.TypeTaskPerformanceRecorded, "emp-4711",
		"urn:warehouse:labor-performance:analytics:TaskPerformanceRecorded:v1", time.Now(), poisonData)

	if err := c.Handle(context.Background(), kafkago.Message{Value: raw}); err != nil {
		t.Fatalf("Handle: %v", err)
	}

	spans := dumpSpans(rec.Ended())
	if strings.Contains(logs.String(), "4711") || strings.Contains(spans, "4711") {
		t.Errorf("payload leaked: logs=%s spans=%s", logs.String(), spans)
	}
	if !strings.Contains(spans, "actual_seconds") {
		t.Errorf("decode failure not recorded on the consume span: %s", spans)
	}
}

func TestDeadLetterWriteHasAProducerSpan(t *testing.T) {
	rec := recordSpans(t)
	reader := kafkago.NewReader(kafkago.ReaderConfig{Brokers: []string{"127.0.0.1:1"}, Topic: "events"})
	t.Cleanup(func() { _ = reader.Close() })
	c := &Consumer{reader: reader, dlqWriter: &kafkago.Writer{
		Addr: kafkago.TCP("127.0.0.1:1"), Topic: "events.dlq", MaxAttempts: 1,
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := c.dlqPublish(ctx, kafkago.Message{}, context.DeadlineExceeded); err == nil {
		t.Fatal("want an error from an unreachable broker")
	}

	spans := rec.Ended()
	if len(spans) != 1 || spans[0].Name() != "kafka.publish events.dlq" || spans[0].Status().Description == "" {
		t.Fatalf("spans = %s", dumpSpans(spans))
	}
}
