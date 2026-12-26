package metrics

import (
	"math"
	"testing"
	"time"
)

func TestSnapshotCalculatesWindowMetrics(t *testing.T) {
	var window Window
	window.Record(10*time.Millisecond, false)
	window.Record(30*time.Millisecond, true)

	qps, average, p99, errorRate := window.Snapshot()
	if math.Abs(qps-2.0/60.0) > 0.000001 || average != 20 || p99 != 30 || errorRate != 0.5 {
		t.Fatalf("unexpected metrics qps=%f average=%f p99=%f error=%f", qps, average, p99, errorRate)
	}
}

func TestEmptySnapshotReturnsZeroes(t *testing.T) {
	var window Window
	qps, average, p99, errorRate := window.Snapshot()
	if qps != 0 || average != 0 || p99 != 0 || errorRate != 0 {
		t.Fatalf("unexpected empty metrics %f %f %f %f", qps, average, p99, errorRate)
	}
}
