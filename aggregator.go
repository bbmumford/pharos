package pharos

import (
	"context"
	"sync"
	"time"
)

// AggregatorConfig wires an UptimeAggregator. Store is required.
type AggregatorConfig struct {
	Store StatusStore
	// Interval between aggregation runs in the Start loop (default 1h).
	Interval time.Duration
	// SampleLimit is how many recent checks per endpoint to scan (default 2880 ≈ one day at 30s).
	SampleLimit int
	// Now is the clock (default time.Now); injectable for tests.
	Now func() time.Time
	// Logf is an optional diagnostic sink; nil ⇒ silent.
	Logf func(string, ...any)
}

// UptimeAggregator rolls health checks up into daily uptime metrics. Each run aggregates today and
// yesterday (yesterday too, to backfill checks a prior run missed) for every endpoint.
type UptimeAggregator struct {
	store       StatusStore
	interval    time.Duration
	sampleLimit int
	now         func() time.Time
	logf        func(string, ...any)
	stopCh      chan struct{}
	wg          sync.WaitGroup
	life        lifecycle
}

// NewUptimeAggregator validates the config and returns an aggregator.
func NewUptimeAggregator(c AggregatorConfig) (*UptimeAggregator, error) {
	if c.Store == nil {
		return nil, &configError{"pharos: AggregatorConfig.Store is required"}
	}
	a := &UptimeAggregator{
		store:       c.Store,
		interval:    c.Interval,
		sampleLimit: c.SampleLimit,
		now:         c.Now,
		logf:        c.Logf,
		stopCh:      make(chan struct{}),
	}
	if a.interval <= 0 {
		a.interval = time.Hour
	}
	if a.sampleLimit <= 0 {
		a.sampleLimit = 2880
	}
	if a.now == nil {
		a.now = time.Now
	}
	if a.logf == nil {
		a.logf = func(string, ...any) {}
	}
	return a, nil
}

// Start runs an initial aggregation then repeats every Interval until Stop.
// It may run on its own goroutine: a Start that Stop has already ended
// returns at once.
func (a *UptimeAggregator) Start() {
	if !a.life.begin(&a.wg) {
		return
	}
	defer a.wg.Done()
	a.RunOnce(context.Background())
	ticker := time.NewTicker(a.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			a.RunOnce(context.Background())
		case <-a.stopCh:
			return
		}
	}
}

// Stop halts the loop and waits for it to exit; a second Stop does nothing more.
func (a *UptimeAggregator) Stop() {
	a.life.end(a.stopCh)
	a.wg.Wait()
}

// lifecycle orders a loop's Start, which may run on its own goroutine, against
// its Stop: begin counts the loop on its WaitGroup only while Stop has not
// run, under the lock end takes, so Stop's Wait never runs beside that Add and
// never returns while a loop it did not see is about to start.
type lifecycle struct {
	mu      sync.Mutex
	stopped bool
}

// begin adds the loop to wg and answers true, or answers false once end ran.
func (l *lifecycle) begin(wg *sync.WaitGroup) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopped {
		return false
	}
	wg.Add(1)
	return true
}

// end marks the loop stopped and closes stop, once.
func (l *lifecycle) end(stop chan struct{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.stopped {
		l.stopped = true
		close(stop)
	}
}

// RunOnce aggregates today and yesterday for every endpoint. Exported so a consumer can drive it and
// for testing.
func (a *UptimeAggregator) RunOnce(ctx context.Context) {
	endpoints, err := a.store.GetAllEndpoints(ctx)
	if err != nil {
		a.logf("aggregator: get endpoints: %v", err)
		return
	}
	today := a.now().Format("2006-01-02")
	yesterday := a.now().AddDate(0, 0, -1).Format("2006-01-02")
	for _, ep := range endpoints {
		a.AggregateForDate(ctx, ep.Slug, today)
		a.AggregateForDate(ctx, ep.Slug, yesterday)
	}
}

// AggregateForDate computes and upserts one endpoint's uptime metric for one UTC day ("YYYY-MM-DD"):
// uptime% = operational / total over the checks whose instant falls in that day, plus average
// response time. A day with no checks writes nothing. Exported for one-off recompute and testing.
func (a *UptimeAggregator) AggregateForDate(ctx context.Context, endpointSlug, date string) {
	checks, err := a.store.GetRecentChecks(ctx, endpointSlug, a.sampleLimit)
	if err != nil {
		a.logf("aggregator: get checks %s: %v", endpointSlug, err)
		return
	}
	dateStart, err := time.Parse("2006-01-02", date)
	if err != nil {
		a.logf("aggregator: bad date %q: %v", date, err)
		return
	}
	dateEnd := dateStart.AddDate(0, 0, 1)

	var total, successful int
	var totalResponse int64
	for _, c := range checks {
		t := time.Unix(c.CheckedAt, 0)
		if t.Before(dateStart) || t.After(dateEnd) {
			continue
		}
		total++
		if c.Status == StatusOperational {
			successful++
		}
		totalResponse += int64(c.ResponseTimeMS)
	}
	if total == 0 {
		return
	}
	if err := a.store.UpsertUptimeMetric(ctx, &UptimeMetric{
		EndpointSlug:      endpointSlug,
		Date:              date,
		UptimePercent:     float64(successful) / float64(total) * 100,
		TotalChecks:       total,
		SuccessfulChecks:  successful,
		AvgResponseTimeMS: int(totalResponse / int64(total)),
	}); err != nil {
		a.logf("aggregator: upsert metric %s %s: %v", endpointSlug, date, err)
	}
}
