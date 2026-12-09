package worker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeStore struct {
	claim func(
		context.Context,
		int,
		time.Duration,
	) ([]Event, error)

	finish func(
		context.Context,
		[]Completion,
	) (int, error)
}

func (f *fakeStore) Claim(
	ctx context.Context,
	limit int,
	lease time.Duration,
) ([]Event, error) {
	return f.claim(ctx, limit, lease)
}

func (f *fakeStore) Finish(
	ctx context.Context,
	items []Completion,
) (int, error) {
	return f.finish(ctx, items)
}

type publisherFunc func(
	context.Context,
	[]Event,
	[]PublishStatus,
) (int, error)

func (f publisherFunc) Publish(
	ctx context.Context,
	events []Event,
	results []PublishStatus,
) (int, error) {
	return f(ctx, events, results)
}

func testEvent(n byte) Event {
	return Event{
		ID: EventID{
			6:  0x40,
			8:  0x80,
			15: n,
		},

		Payload: []byte(`{"test":true}`),

		LeaseToken: 42,
		LeaseUntil: time.Now().Add(time.Minute),

		CreatedAt: time.Now(),
	}
}

func testRelay(
	t *testing.T,
	store Store,
	publisher Publisher,
) *Relay {
	t.Helper()

	cfg := DefaultConfig()

	cfg.Workers = 1

	logger := slog.New(
		slog.NewTextHandler(
			io.Discard,
			nil,
		),
	)

	relay, err := New(
		cfg,
		store,
		publisher,
		logger,
	)

	if err != nil {
		t.Fatal(err)
	}

	return relay
}

func executeTestCycle(
	ctx context.Context,
	relay *Relay,
) time.Duration {
	state := workerState{
		scheduler: newScheduler(
			relay.cfg,
		),
	}

	return relay.cycle(
		ctx,
		0,
		&state,
		&relay.metrics[0],
	)
}

// ============================================================
// PARTIAL PIPELINE FAILURE
// ============================================================

func TestPartialPipelinePreservesIndividualResults(
	t *testing.T,
) {
	events := []Event{
		testEvent(1),
		testEvent(2),
		testEvent(3),
	}

	var saved []Completion

	store := &fakeStore{
		claim: func(
			_ context.Context,
			_ int,
			_ time.Duration,
		) ([]Event, error) {
			return events, nil
		},

		finish: func(
			_ context.Context,
			items []Completion,
		) (int, error) {
			saved = append(
				[]Completion(nil),
				items...,
			)

			return 2, nil
		},
	}

	publisher := publisherFunc(
		func(
			_ context.Context,
			_ []Event,
			results []PublishStatus,
		) (int, error) {
			results[0] = PublishConfirmed
			results[1] = PublishUnconfirmed
			results[2] = PublishNotAttempted

			return 2, io.ErrUnexpectedEOF
		},
	)

	relay := testRelay(
		t,
		store,
		publisher,
	)

	executeTestCycle(
		context.Background(),
		relay,
	)

	if len(saved) != 3 {
		t.Fatalf(
			"expected 3 completions, got %d",
			len(saved),
		)
	}

	if saved[0].FailureCode != "" {
		t.Fatal("confirmed event marked as failed")
	}

	if saved[0].RetryAfter <
		relay.cfg.RepublishAfter {
		t.Fatal("confirmed event scheduled incorrectly")
	}

	if saved[1].FailureCode != "REDIS_UNCONFIRMED" {
		t.Fatal("unknown publication outcome lost")
	}

	if saved[2].FailureCode != "NOT_ATTEMPTED" {
		t.Fatal("unsubmitted command outcome lost")
	}

	for i, item := range saved {
		if item.ID != events[i].ID ||
			item.LeaseToken != events[i].LeaseToken {
			t.Fatal("event identity or fencing token changed")
		}
	}

	stats := relay.Stats()

	if stats.Claimed != 3 ||
		stats.Attempted != 2 ||
		stats.Confirmed != 1 ||
		stats.Unconfirmed != 1 ||
		stats.NotAttempted != 1 ||
		stats.FinishApplied != 2 ||
		stats.FinishSkipped != 1 ||
		stats.BrokerErrors != 1 {
		t.Fatalf("unexpected metrics: %+v", stats)
	}
}

// ============================================================
// UNKNOWN SQL FINALIZATION
// ============================================================

func TestFinishFailureDoesNotImmediatelyRepublish(
	t *testing.T,
) {
	var publishCalls int

	store := &fakeStore{
		claim: func(
			_ context.Context,
			_ int,
			_ time.Duration,
		) ([]Event, error) {
			return []Event{
				testEvent(1),
			}, nil
		},

		finish: func(
			_ context.Context,
			_ []Completion,
		) (int, error) {
			return 0, io.ErrUnexpectedEOF
		},
	}

	publisher := publisherFunc(
		func(
			_ context.Context,
			_ []Event,
			results []PublishStatus,
		) (int, error) {
			publishCalls++

			results[0] = PublishConfirmed

			return 1, nil
		},
	)

	relay := testRelay(
		t,
		store,
		publisher,
	)

	delay := executeTestCycle(
		context.Background(),
		relay,
	)

	if publishCalls != 1 {
		t.Fatal("unexpected immediate XADD retry")
	}

	if delay <= 0 {
		t.Fatal("missing storage failure backoff")
	}

	if relay.Stats().FinishErrors != 1 {
		t.Fatal("storage failure not recorded")
	}
}

// ============================================================
// INVALID EVENT
// ============================================================

func TestInvalidEventIsNotSilentlyDiscarded(
	t *testing.T,
) {
	store := &fakeStore{
		claim: func(
			_ context.Context,
			_ int,
			_ time.Duration,
		) ([]Event, error) {
			return []Event{
				testEvent(1),
			}, nil
		},

		finish: func(
			_ context.Context,
			items []Completion,
		) (int, error) {
			if len(items) != 1 {
				t.Fatal("missing invalid event completion")
			}

			if items[0].FailureCode != "EVENT_INVALID" {
				t.Fatal("missing failure code")
			}

			if items[0].RetryAfter < time.Minute {
				t.Fatal("invalid event will cause a hot loop")
			}

			return 1, nil
		},
	}

	publisher := publisherFunc(
		func(
			_ context.Context,
			_ []Event,
			results []PublishStatus,
		) (int, error) {
			results[0] = PublishInvalid

			return 0, nil
		},
	)

	relay := testRelay(t, store, publisher)

	executeTestCycle(
		context.Background(),
		relay,
	)

	stats := relay.Stats()

	if stats.Invalid != 1 ||
		stats.Confirmed != 0 ||
		stats.BrokerErrors != 0 {
		t.Fatalf("unexpected metrics: %+v", stats)
	}
}

// ============================================================
// GRACEFUL DRAIN
// ============================================================

func TestClaimedBatchFinishesDuringCancellation(
	t *testing.T,
) {
	ctx, cancel := context.WithCancel(
		context.Background(),
	)
	defer cancel()

	var finished bool

	store := &fakeStore{
		claim: func(
			_ context.Context,
			_ int,
			_ time.Duration,
		) ([]Event, error) {
			// Simulate cancellation immediately after
			// committing the lease acquisition.
			cancel()

			return []Event{
				testEvent(1),
			}, nil
		},

		finish: func(
			ctx context.Context,
			items []Completion,
		) (int, error) {
			if ctx.Err() != nil {
				t.Fatal("cleanup context was canceled")
			}

			if _, ok := ctx.Deadline(); !ok {
				t.Fatal("cleanup has no deadline")
			}

			if len(items) != 1 {
				t.Fatal("claimed work was abandoned")
			}

			finished = true

			return 1, nil
		},
	}

	publisher := publisherFunc(
		func(
			ctx context.Context,
			_ []Event,
			results []PublishStatus,
		) (int, error) {
			if ctx.Err() != nil {
				t.Fatal("in-flight publication canceled")
			}

			if _, ok := ctx.Deadline(); !ok {
				t.Fatal("publication has no deadline")
			}

			results[0] = PublishConfirmed

			return 1, nil
		},
	)

	relay := testRelay(t, store, publisher)

	executeTestCycle(ctx, relay)

	if !finished {
		t.Fatal("in-flight batch was not finalized")
	}
}

// ============================================================
// CIRCUIT BREAKER
// ============================================================

func TestCircuitRejectsLateSuccess(
	t *testing.T,
) {
	b := circuit{
		cfg: DefaultConfig(),
	}

	now := time.Now()

	first, _, ok := b.acquire(now)
	if !ok {
		t.Fatal("closed circuit rejected request")
	}

	second, _, ok := b.acquire(now)
	if !ok {
		t.Fatal("closed circuit rejected request")
	}

	delay := b.complete(
		first,
		brokerFailed,
		now,
	)

	// Late success belongs to the old generation.
	b.complete(
		second,
		brokerHealthy,
		now,
	)

	if _, _, ok := b.acquire(now); ok {
		t.Fatal("late success incorrectly closed circuit")
	}

	later := now.Add(
		delay + time.Millisecond,
	)

	probe, _, ok := b.acquire(later)

	if !ok || !probe.probe {
		t.Fatal("missing half-open probe")
	}

	if _, _, ok := b.acquire(later); ok {
		t.Fatal("multiple simultaneous recovery probes")
	}

	b.complete(
		probe,
		brokerHealthy,
		later,
	)

	next, _, ok := b.acquire(later)

	if !ok || next.probe {
		t.Fatal("successful probe did not close circuit")
	}
}

func TestConcurrentHalfOpenAdmission(
	t *testing.T,
) {
	b := circuit{
		cfg: DefaultConfig(),
	}

	now := time.Now()

	ticket, _, ok := b.acquire(now)
	if !ok {
		t.Fatal("unexpected admission failure")
	}

	delay := b.complete(
		ticket,
		brokerFailed,
		now,
	)

	later := now.Add(
		delay + time.Millisecond,
	)

	var admitted atomic.Int32

	var wg sync.WaitGroup

	for i := 0; i < 64; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			p, _, ok := b.acquire(later)

			if ok && p.probe {
				admitted.Add(1)
			}
		}()
	}

	wg.Wait()

	if admitted.Load() != 1 {
		t.Fatalf(
			"expected one recovery probe, got %d",
			admitted.Load(),
		)
	}
}

// ============================================================
// ADAPTIVE BATCH CONTROL
// ============================================================

func TestSchedulerAIMD(t *testing.T) {
	cfg := DefaultConfig()

	s := newScheduler(cfg)

	initial := s.batch

	for i := 0; i < 2; i++ {
		s.observe(
			initial,
			initial,
			time.Millisecond,
			true,
			false,
		)
	}

	expected := initial + cfg.BatchStep

	if s.batch != expected {
		t.Fatal("additive increase failed")
	}

	s.observe(
		expected,
		expected,
		cfg.TargetCycle*2,
		true,
		false,
	)

	if s.batch != expected/2 {
		t.Fatal("multiplicative decrease failed")
	}

	for i := 0; i < 20; i++ {
		s.observe(
			s.batch,
			s.batch,
			time.Millisecond,
			false,
			false,
		)
	}

	if s.batch != cfg.BatchMin {
		t.Fatal("batch fell below minimum")
	}
}

func TestPollingRemainsBounded(t *testing.T) {
	cfg := DefaultConfig()

	s := newScheduler(cfg)

	for i := 0; i < 100; i++ {
		delay := s.onEmpty()

		if delay < cfg.PollMin ||
			delay > cfg.PollMax {
			t.Fatalf(
				"unbounded polling delay: %s",
				delay,
			)
		}
	}
}

func TestLeaseBudgetValidation(t *testing.T) {
	cfg := DefaultConfig()

	cfg.LeaseDuration = 5 * time.Second

	if err := cfg.validate(); err == nil {
		t.Fatal("invalid lease budget accepted")
	}
}

func TestRelayCannotRunTwice(t *testing.T) {
	relay := testRelay(
		t,
		&fakeStore{},
		publisherFunc(nil),
	)

	ctx, cancel := context.WithCancel(
		context.Background(),
	)

	cancel()

	if err := relay.Run(ctx); err != nil {
		t.Fatal(err)
	}

	err := relay.Run(ctx)

	if !errors.Is(err, ErrAlreadyStarted) {
		t.Fatalf("unexpected lifecycle result: %v", err)
	}
}

// ============================================================
// MICROBENCHMARKS
// ============================================================

func BenchmarkSchedulerAIMD(b *testing.B) {
	s := newScheduler(
		DefaultConfig(),
	)

	b.ReportAllocs()

	for b.Loop() {
		s.observe(
			s.batch,
			s.batch,
			time.Millisecond,
			true,
			false,
		)
	}
}

func BenchmarkCircuitClosed(b *testing.B) {
	c := circuit{
		cfg: DefaultConfig(),
	}

	now := time.Now()

	b.ReportAllocs()

	for b.Loop() {
		ticket, _, ok := c.acquire(now)

		if !ok {
			b.Fatal("unexpected circuit rejection")
		}

		c.complete(
			ticket,
			brokerHealthy,
			now,
		)
	}
}

func BenchmarkCompletionConstruction(
	b *testing.B,
) {
	cfg := DefaultConfig()

	event := testEvent(1)

	b.ReportAllocs()

	for b.Loop() {
		result := makeCompletion(
			event,
			PublishConfirmed,
			cfg,
			0,
		)

		if result.LeaseToken != event.LeaseToken {
			b.Fatal("fencing token changed")
		}
	}
}
