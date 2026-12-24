package kafka

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"
)

// The topic wait (ADR 0041) is a busy loop only in shape: it must exit the
// moment every topic exists, keep retrying while it does not (no upper
// bound), log the wait at most every ~10 s, and turn a cancelled context
// into a clean stop . lazyReader must defer the reader — and so the
// group join, which happens inside kafkago.NewReader — until after the wait.

// probeStub scripts what the broker answers and counts the polls.
type probeStub struct {
	calls  int
	answer func(call int) (map[string]bool, error)
}

func (p *probeStub) probe(_ context.Context, _ []string, _ []string) (map[string]bool, error) {
	p.calls++
	return p.answer(p.calls)
}

// sleepStub records the backoff delays without sleeping.
type sleepStub struct{ delays []time.Duration }

func (s *sleepStub) sleep(_ context.Context, d time.Duration) error {
	s.delays = append(s.delays, d)
	return nil
}

func waitWithProbe(probe func(int) (map[string]bool, error)) (topicWait, *probeStub, *sleepStub) {
	stub := &probeStub{answer: probe}
	s := &sleepStub{}
	return topicWait{
		brokers: []string{"b:9092"}, topics: []string{"t"},
		logger: quiet(), probe: stub.probe, sleep: s.sleep, logEvery: time.Hour,
	}, stub, s
}

func TestTopicWaitReturnsOnceEveryTopicExists(t *testing.T) {
	w, probe, sleeps := waitWithProbe(func(int) (map[string]bool, error) {
		return map[string]bool{"t": true}, nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := w.await(ctx); err != nil {
		t.Fatalf("await = %v, want nil", err)
	}
	if probe.calls != 1 || len(sleeps.delays) != 0 {
		t.Fatalf("calls=%d sleeps=%v, want 1 poll and no sleep", probe.calls, sleeps.delays)
	}
}

func TestTopicWaitRetriesUntilTheTopicAppears(t *testing.T) {
	w, probe, sleeps := waitWithProbe(func(call int) (map[string]bool, error) {
		if call < 4 {
			return nil, nil // missing on the first three polls
		}
		return map[string]bool{"t": true}, nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := w.await(ctx); err != nil {
		t.Fatalf("await = %v, want nil", err)
	}
	if probe.calls != 4 {
		t.Fatalf("polls = %d, want 4", probe.calls)
	}
	want := []time.Duration{topicWaitInitial, 2 * topicWaitInitial, 4 * topicWaitInitial}
	if len(sleeps.delays) != len(want) {
		t.Fatalf("delays = %v, want %v", sleeps.delays, want)
	}
	for i := range want {
		if sleeps.delays[i] != want[i] {
			t.Fatalf("delay %d = %v, want %v (doubling backoff)", i, sleeps.delays[i], want[i])
		}
	}
}

func TestTopicWaitBackoffIsCapped(t *testing.T) {
	w, _, sleeps := waitWithProbe(func(int) (map[string]bool, error) { return nil, nil })
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_ = w.await(ctx) // never succeeds; the timeout ends it
	if len(sleeps.delays) == 0 {
		t.Fatal("no sleeps recorded")
	}
	for _, d := range sleeps.delays {
		if d > topicWaitMax {
			t.Fatalf("delay %v exceeds the cap %v", d, topicWaitMax)
		}
	}
}

func TestTopicWaitSurvivesProbeErrorsAndExitsCleanOnCancel(t *testing.T) {
	w, probe, _ := waitWithProbe(func(int) (map[string]bool, error) {
		return nil, errors.New("broker unreachable") // e.g. broker down at boot
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	err := w.await(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("await = %v, want the context error (clean exit, never a hard failure)", err)
	}
	if probe.calls < 2 {
		t.Fatalf("polls = %d, want retries despite probe errors", probe.calls)
	}
}

func TestTopicWaitCancelledContextIsACleanStop(t *testing.T) {
	// The sleep is real: the cancellation must cut it short.
	w := topicWait{
		brokers: []string{"b:9092"}, topics: []string{"t"}, logger: quiet(),
		probe:    func(context.Context, []string, []string) (map[string]bool, error) { return nil, nil },
		logEvery: time.Hour,
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()
	start := time.Now()
	if err := w.await(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("await = %v, want context.Canceled", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("await took %v; cancellation must cut the sleep short", elapsed)
	}
}

func TestTopicWaitLogsTheMissingTopicsAtMostEveryLogEvery(t *testing.T) {
	logs := &bytes.Buffer{}
	w := topicWait{
		brokers: []string{"b:9092"}, topics: []string{"t"}, logger: slog.New(slog.NewTextHandler(logs, nil)),
		probe:    func(context.Context, []string, []string) (map[string]bool, error) { return nil, nil },
		sleep:    func(context.Context, time.Duration) error { return nil },
		logEvery: time.Hour, // one log for the first miss, none after
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_ = w.await(ctx)
	n := strings.Count(logs.String(), "consumed topics do not exist yet")
	if n != 1 {
		t.Fatalf("logged %d times, want exactly 1 (first miss; then at most once per logEvery)", n)
	}
	if !strings.Contains(logs.String(), "missing_topics=[t]") {
		t.Fatalf("log line does not name the missing topic: %s", logs.String())
	}
}

func TestTopicWaitZeroValueIsANoop(t *testing.T) {
	// Struct-literal consumers (every unit test) must not wait.
	w := topicWait{}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := w.await(ctx); err != nil {
		t.Fatalf("await = %v, want nil", err)
	}
	if time.Since(start) > 10*time.Millisecond {
		t.Fatal("zero-value wait slept; it must be a no-op")
	}
}

func TestLazyReaderBuildsOneRealReader(t *testing.T) {
	// A real kafkago.Reader starts joining a group inside NewReader; the
	// point here is only that open builds exactly one reader, from the
	// consumer's own config, get/close see nothing before open, and close
	// releases it afterwards.
	l := &lazyReader{cfg: kafkago.ReaderConfig{Brokers: []string{"127.0.0.1:1"}, Topic: "lazy-reader-test", GroupID: "g", StartOffset: kafkago.FirstOffset}}
	if l.get() != nil {
		t.Fatal("get before open built a reader")
	}
	if err := l.close(); err != nil {
		t.Fatalf("close before open = %v, want nil (nothing to release)", err)
	}
	r1 := l.open()
	if r1 == nil {
		t.Fatal("open built no reader")
	}
	if r2 := l.open(); r2 != r1 || l.get() != r1 {
		t.Fatal("open built a second reader; it must build exactly one")
	}
	cfg := r1.Config()
	if cfg.Topic != "lazy-reader-test" || cfg.GroupID != "g" || cfg.StartOffset != kafkago.FirstOffset {
		t.Fatalf("reader topic/group/offset = %q/%q/%d, want the consumer's own config", cfg.Topic, cfg.GroupID, cfg.StartOffset)
	}
	if err := l.close(); err != nil {
		t.Fatalf("close = %v, want nil", err)
	}
}

func TestConstructorsDoNotJoinBeforeRun(t *testing.T) {
	a := NewAnalyticsConsumer([]string{"127.0.0.1:1"}, nil, nil, nil, nil)
	if a.Reader != nil || a.lazy.built != nil {
		t.Fatal("NewAnalyticsConsumer built a reader: the group would join before the topic wait")
	}
	if len(a.wait.topics) != 1 || a.wait.topics[0] != a.lazy.cfg.Topic {
		t.Fatalf("analytics wait topics = %v, want [%s]", a.wait.topics, a.lazy.cfg.Topic)
	}
	if a.lazy.cfg.StartOffset != kafkago.FirstOffset {
		t.Fatal("the analytics reader config lost FirstOffset")
	}
	c := NewConsumer([]string{"127.0.0.1:1"}, "g", nil, nil)
	if c.reader != nil || c.lazy.built != nil {
		t.Fatal("NewConsumer built a reader: the group would join before the topic wait")
	}
	if len(c.wait.topics) != 1 || c.wait.topics[0] != c.lazy.cfg.Topic {
		t.Fatalf("consumer wait topics = %v, want [%s]", c.wait.topics, c.lazy.cfg.Topic)
	}
	if err := errors.Join(a.Close(), c.Close()); err != nil {
		t.Fatalf("Close before Run = %v, want nil", err)
	}
}

func TestRunCancelledDuringTheWaitIsACleanStop(t *testing.T) {
	noTopic := func(context.Context, []string, []string) (map[string]bool, error) { return nil, nil }
	a := NewAnalyticsConsumer([]string{"127.0.0.1:1"}, nil, nil, nil, quiet())
	a.wait.probe = noTopic
	c := NewConsumer([]string{"127.0.0.1:1"}, "g", nil, quiet())
	c.wait.probe = noTopic
	runs := map[string]func(context.Context) error{"analytics": a.Run, "consumer": c.Run}
	built := map[string]func() bool{"analytics": func() bool { return a.lazy.built != nil }, "consumer": func() bool { return c.lazy.built != nil }}
	for name, run := range runs {
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			time.Sleep(20 * time.Millisecond)
			cancel()
		}()
		if err := run(ctx); err != nil {
			t.Fatalf("%s: Run cancelled during the wait = %v, want nil (clean stop)", name, err)
		}
		if built[name]() {
			t.Fatalf("%s: a reader was built although the topic never appeared", name)
		}
	}
}

func TestMissingTopicsNamesOnlyTheAbsentOnes(t *testing.T) {
	got := missingTopics([]string{"a", "b"}, map[string]bool{"b": true})
	if len(got) != 1 || got[0] != "a" {
		t.Fatalf("missingTopics = %v, want [a]", got)
	}
}

// quiet is a logger that discards everything.
func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }
