package pharos

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestAggregator_UptimeAndAverageForDate(t *testing.T) {
	store := NewMemStore()
	store.now = at1000
	// day bucket for 2021-01-01 (UTC midnight) = 1609459200; place checks at noon that day.
	const noon = int64(1609459200 + 43200)
	for i, s := range []struct {
		status string
		rtt    int
	}{
		{StatusOperational, 10},
		{StatusOperational, 20},
		{StatusOperational, 30},
		{StatusMajorOutage, 40},
	} {
		if err := store.InsertCheck(ctx, &Check{EndpointSlug: "api", Status: s.status, ResponseTimeMS: s.rtt, CheckedAt: noon + int64(i)}); err != nil {
			t.Fatalf("store.InsertCheck: %v", err)
		}
	}
	// a check on a DIFFERENT day must be excluded
	if err := store.InsertCheck(ctx, &Check{EndpointSlug: "api", Status: StatusMajorOutage, ResponseTimeMS: 999, CheckedAt: noon + 2*86400}); err != nil {
		t.Fatalf("store.InsertCheck: %v", err)
	}

	a, err := NewUptimeAggregator(AggregatorConfig{Store: store, Now: at1000})
	if err != nil {
		t.Fatal(err)
	}
	a.AggregateForDate(ctx, "api", "2021-01-01")

	got, _ := store.GetUptimeMetrics(ctx, "api", "", 100000)
	if len(got) != 1 {
		t.Fatalf("one metric must be written; got %d", len(got))
	}
	m := got[0]
	if m.TotalChecks != 4 || m.SuccessfulChecks != 3 {
		t.Fatalf("only that day's 4 checks (3 operational) count; got total=%d ok=%d", m.TotalChecks, m.SuccessfulChecks)
	}
	if m.UptimePercent != 75.0 {
		t.Fatalf("uptime%% must be 3/4=75; got %v", m.UptimePercent)
	}
	if m.AvgResponseTimeMS != 25 {
		t.Fatalf("avg response = (10+20+30+40)/4 = 25; got %d", m.AvgResponseTimeMS)
	}
}

func TestAggregator_NoChecksWritesNothing(t *testing.T) {
	store := NewMemStore()
	store.now = at1000
	a, _ := NewUptimeAggregator(AggregatorConfig{Store: store, Now: at1000})
	a.AggregateForDate(ctx, "api", "2021-01-01")
	if got, _ := store.GetUptimeMetrics(ctx, "api", "", 100000); len(got) != 0 {
		t.Fatalf("a day with no checks must write no metric; got %d", len(got))
	}
}

func TestAggregator_RunOnceCoversTodayAndYesterday(t *testing.T) {
	fixed := func() time.Time { return time.Unix(1609545600+43200, 0) } // 2021-01-02 noon
	store := NewMemStore()
	store.now = fixed
	if err := store.UpsertEndpoint(ctx, &Endpoint{Slug: "api", ServiceSlug: "svc", Enabled: true}); err != nil {
		t.Fatalf("store.UpsertEndpoint: %v", err)
	}
	if err := store.InsertCheck(ctx, &Check{EndpointSlug: "api", Status: StatusOperational, CheckedAt: 1609459200 + 43200}); err != nil {
		t.Fatalf("store.InsertCheck: %v", err)
	} // 2021-01-01
	if err := store.InsertCheck(ctx, &Check{EndpointSlug: "api", Status: StatusOperational, CheckedAt: 1609545600 + 43200}); err != nil {
		t.Fatalf("store.InsertCheck: %v", err)
	} // 2021-01-02
	a, _ := NewUptimeAggregator(AggregatorConfig{Store: store, Now: fixed})
	a.RunOnce(ctx)
	got, _ := store.GetUptimeMetrics(ctx, "api", "", 100000)
	if len(got) != 2 {
		t.Fatalf("RunOnce must aggregate today AND yesterday; got %d metrics", len(got))
	}
}

// stopTwice calls stop twice and reports a panic of either call as a failure.
func stopTwice(t *testing.T, what string, stop func()) {
	t.Helper()
	for i := 1; i <= 2; i++ {
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("%s: Stop call %d panicked: %v", what, i, r)
				}
			}()
			stop()
		}()
	}
}

// countingStore counts the reads a loop's first step makes: the aggregator's
// endpoint listing and the checker's active incidents.
type countingStore struct {
	StatusStore
	reads atomic.Int32
}

func (c *countingStore) GetAllEndpoints(ctx context.Context) ([]Endpoint, error) {
	c.reads.Add(1)
	return c.StatusStore.GetAllEndpoints(ctx)
}

func (c *countingStore) GetActiveIncidents(ctx context.Context) ([]Incident, error) {
	c.reads.Add(1)
	return c.StatusStore.GetActiveIncidents(ctx)
}

// startsAtOnce fails unless start returns within a second.
func startsAtOnce(t *testing.T, what string, start func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { start(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Errorf("%s: a Start after Stop did not return", what)
	}
}

// A Start run on its own goroutine is ordered against Stop, as a host's driver
// runs it: Stop never waits beside the loop counting itself in (the race
// detector reports that otherwise), a Start after Stop returns at once, and a
// second Stop is safe.
func TestUptimeAggregator_StopIsOrderedAgainstAGoroutineStart(t *testing.T) {
	for range 200 {
		a, err := NewUptimeAggregator(AggregatorConfig{Store: NewMemStore(), Interval: time.Hour, Now: at1000})
		if err != nil {
			t.Fatal(err)
		}
		go a.Start()
		a.Stop()
	}
	store := &countingStore{StatusStore: NewMemStore()}
	a, _ := NewUptimeAggregator(AggregatorConfig{Store: store, Interval: time.Hour, Now: at1000})
	stopTwice(t, "aggregator", a.Stop)
	startsAtOnce(t, "aggregator", a.Start)
	if n := store.reads.Load(); n != 0 {
		t.Errorf("a Start after Stop read the store %d times, want none", n)
	}
}
