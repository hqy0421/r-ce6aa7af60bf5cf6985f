package server

import (
	"sort"
	"sync"
	"time"
)

// Metrics is an optional process-local observer for experiment harnesses. It
// records outcomes and latency without becoming authoritative lease state.
type Metrics struct {
	mu       sync.Mutex
	started  time.Time
	counters map[string]uint64
	latency  map[string]latencyBucket
}

type latencyBucket struct {
	Count   uint64
	Total   time.Duration
	Maximum time.Duration
}
type MetricSample struct {
	Name         string `json:"name"`
	Count        uint64 `json:"count"`
	TotalNanos   int64  `json:"total_nanos,omitempty"`
	MaximumNanos int64  `json:"maximum_nanos,omitempty"`
	AverageNanos int64  `json:"average_nanos,omitempty"`
}
type MetricsSnapshot struct {
	StartedAt   time.Time      `json:"started_at"`
	At          time.Time      `json:"at"`
	UptimeNanos int64          `json:"uptime_nanos"`
	Samples     []MetricSample `json:"samples"`
}

func NewMetrics(now time.Time) *Metrics {
	return &Metrics{started: now, counters: map[string]uint64{}, latency: map[string]latencyBucket{}}
}
func (m *Metrics) Increment(name string) {
	if m == nil || name == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.counters[name]++
}
func (m *Metrics) Observe(name string, duration time.Duration) {
	if m == nil || name == "" {
		return
	}
	if duration < 0 {
		duration = 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	bucket := m.latency[name]
	bucket.Count++
	bucket.Total += duration
	if duration > bucket.Maximum {
		bucket.Maximum = duration
	}
	m.latency[name] = bucket
}
func (m *Metrics) Snapshot(now time.Time) MetricsSnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	snapshot := MetricsSnapshot{StartedAt: m.started, At: now, UptimeNanos: now.Sub(m.started).Nanoseconds()}
	names := map[string]struct{}{}
	for name := range m.counters {
		names[name] = struct{}{}
	}
	for name := range m.latency {
		names[name] = struct{}{}
	}
	ordered := make([]string, 0, len(names))
	for name := range names {
		ordered = append(ordered, name)
	}
	sort.Strings(ordered)
	for _, name := range ordered {
		sample := MetricSample{Name: name, Count: m.counters[name]}
		if bucket, ok := m.latency[name]; ok {
			if sample.Count == 0 {
				sample.Count = bucket.Count
			}
			sample.TotalNanos = bucket.Total.Nanoseconds()
			sample.MaximumNanos = bucket.Maximum.Nanoseconds()
			if bucket.Count > 0 {
				sample.AverageNanos = (bucket.Total / time.Duration(bucket.Count)).Nanoseconds()
			}
		}
		snapshot.Samples = append(snapshot.Samples, sample)
	}
	return snapshot
}

type Timer struct {
	metrics *Metrics
	name    string
	start   time.Time
	once    sync.Once
}

func (m *Metrics) Start(name string, now time.Time) *Timer {
	return &Timer{metrics: m, name: name, start: now}
}
func (t *Timer) Stop(now time.Time) {
	if t == nil {
		return
	}
	t.once.Do(func() { t.metrics.Observe(t.name, now.Sub(t.start)) })
}
