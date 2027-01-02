package kafka

import (
	"context"
	"testing"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"
)

func TestRelaySinkStartsOneProducerSpanPerMessageUnderTheStoredContext(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(noop.NewTracerProvider())
		otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())
	})
	const stored = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	w := &recordingWriter{}
	msg := Encoded{Topic: "topic-a", Headers: []kafkago.Header{{Key: "traceparent", Value: []byte(stored)}}}

	if err := (&RelaySink{Writer: w}).Send(context.Background(), msg, msg); err != nil {
		t.Fatal(err)
	}

	spans := rec.Ended()
	if len(spans) != 2 {
		t.Fatalf("spans = %d, want one per message", len(spans))
	}
	sc := spans[0].SpanContext()
	if spans[0].Parent().SpanID().String() != "00f067aa0ba902b7" {
		t.Errorf("parent = %s, want the stored context", spans[0].Parent().SpanID())
	}
	want := "00-" + sc.TraceID().String() + "-" + sc.SpanID().String() + "-01"
	if got := string(w.msgs[0].Headers[0].Value); got != want {
		t.Errorf("traceparent = %s, want %s", got, want)
	}
	if string(msg.Headers[0].Value) != stored {
		t.Error("the stored headers must not be mutated")
	}
}
