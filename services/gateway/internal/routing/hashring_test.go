package routing

import (
	"strconv"
	"testing"
)

func TestHashRingRoutesDeterministicallyAndUpdates(t *testing.T) {
	ring, err := NewHashRing(64)
	if err != nil {
		t.Fatal(err)
	}
	if _, found := ring.Get("doc-1"); found {
		t.Fatal("empty ring unexpectedly returned a shard")
	}

	ring.Update([]string{"shard-1", "shard-2"})
	first, found := ring.Get("doc-1")
	if !found {
		t.Fatal("ring did not route a key")
	}
	second, _ := ring.Get("doc-1")
	if first != second {
		t.Fatalf("route changed for stable topology: %q then %q", first, second)
	}

	ring.Update([]string{"shard-1", "shard-2", "shard-3", "shard-4"})
	shard, found := ring.Get("doc-1")
	if !found || shard < "shard-1" || shard > "shard-4" {
		t.Fatalf("unexpected route after topology update: %q", shard)
	}
}

func TestHashRingDistributesKeys(t *testing.T) {
	ring, err := NewHashRing(64)
	if err != nil {
		t.Fatal(err)
	}
	ring.Update([]string{"shard-1", "shard-2"})

	counts := map[string]int{}
	for key := range 10000 {
		shard, _ := ring.Get("document-" + strconv.Itoa(key))
		counts[shard]++
	}
	if counts["shard-1"] < 3000 || counts["shard-2"] < 3000 {
		t.Fatalf("key distribution is too uneven: %#v", counts)
	}
}
