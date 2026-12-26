package idgen

import (
	"sync"
	"testing"
	"time"
)

func TestSnowflakeConcurrentIDsAreUnique(t *testing.T) {
	generator, err := New(7)
	if err != nil {
		t.Fatal(err)
	}

	const count = 5000
	ids := make(chan uint64, count)
	var workers sync.WaitGroup
	for range 8 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for range count / 8 {
				id, err := generator.Next()
				if err != nil {
					t.Errorf("generate ID: %v", err)
					return
				}
				ids <- id
			}
		}()
	}
	workers.Wait()
	close(ids)

	seen := make(map[uint64]struct{}, count)
	for id := range ids {
		if _, exists := seen[id]; exists {
			t.Fatalf("duplicate ID %d", id)
		}
		seen[id] = struct{}{}
	}
	if len(seen) != count {
		t.Fatalf("generated %d IDs, want %d", len(seen), count)
	}
}

func TestSnowflakeRejectsClockRollback(t *testing.T) {
	generator, err := New(1)
	if err != nil {
		t.Fatal(err)
	}

	clock := time.Date(2026, time.January, 1, 0, 0, 1, 0, time.UTC)
	generator.now = func() time.Time { return clock }
	if _, err := generator.Next(); err != nil {
		t.Fatal(err)
	}
	clock = clock.Add(-time.Millisecond)
	if _, err := generator.Next(); err == nil {
		t.Fatal("expected clock rollback to return an error")
	}
}
