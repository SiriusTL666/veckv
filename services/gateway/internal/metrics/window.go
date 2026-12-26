package metrics

import (
	"sort"
	"sync"
	"time"
)

const windowDuration = 60 * time.Second

type observation struct {
	at       time.Time
	duration time.Duration
	failed   bool
}

type Window struct {
	mu           sync.Mutex
	observations []observation
}

func (window *Window) Record(duration time.Duration, failed bool) {
	window.mu.Lock()
	defer window.mu.Unlock()
	now := time.Now()
	window.prune(now)
	window.observations = append(window.observations, observation{
		at:       now,
		duration: duration,
		failed:   failed,
	})
}

func (window *Window) Snapshot() (qps, averageLatencyMS, p99LatencyMS, errorRate float64) {
	now := time.Now()
	window.mu.Lock()
	defer window.mu.Unlock()
	window.prune(now)
	if len(window.observations) == 0 {
		return 0, 0, 0, 0
	}

	latencies := make([]time.Duration, 0, len(window.observations))
	var total time.Duration
	var failures int
	for _, item := range window.observations {
		latencies = append(latencies, item.duration)
		total += item.duration
		if item.failed {
			failures++
		}
	}
	sort.Slice(latencies, func(left, right int) bool { return latencies[left] < latencies[right] })
	p99Index := (len(latencies)*99 + 99) / 100
	if p99Index > len(latencies) {
		p99Index = len(latencies)
	}

	count := float64(len(latencies))
	return count / windowDuration.Seconds(),
		total.Seconds() * 1000 / count,
		latencies[p99Index-1].Seconds() * 1000,
		float64(failures) / count
}

func (window *Window) prune(now time.Time) {
	cutoff := now.Add(-windowDuration)
	firstValid := 0
	for firstValid < len(window.observations) && window.observations[firstValid].at.Before(cutoff) {
		firstValid++
	}
	if firstValid > 0 {
		window.observations = append([]observation(nil), window.observations[firstValid:]...)
	}
}
