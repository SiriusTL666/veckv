package storage

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"veckv/gen/go/kvpb"
)

func TestStorePutGetDeleteBatchGet(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatalf("Open() error: %v", err)
	}
	defer s.Close()

	e1, err := s.Put("doc-1", "hello raft", `{"author":"Alice","year":2026}`)
	if err != nil {
		t.Fatalf("Put doc-1 error: %v", err)
	}
	if e1.GetSeq() != 1 || e1.GetOp() != OpPut {
		t.Fatalf("unexpected entry e1: %+v", e1)
	}

	e2, err := s.Put("doc-2", "hello kv", `{"author":"Bob","year":2025}`)
	if err != nil {
		t.Fatalf("Put doc-2 error: %v", err)
	}
	if e2.GetSeq() != 2 {
		t.Fatalf("seq = %d, want 2", e2.GetSeq())
	}

	// Overwrite doc-1: seq increments to 3, docCount stays 2.
	e3, err := s.Put("doc-1", "hello raft v2", `{"author":"Alice","year":2026}`)
	if err != nil {
		t.Fatalf("overwrite doc-1 error: %v", err)
	}
	if e3.GetSeq() != 3 {
		t.Fatalf("seq = %d, want 3", e3.GetSeq())
	}

	count, seq := s.Stats()
	if count != 2 || seq != 3 {
		t.Fatalf("Stats() = (%d, %d), want (2, 3)", count, seq)
	}

	doc, found, err := s.Get("doc-1")
	if err != nil || !found {
		t.Fatalf("Get(doc-1) = (%v, %v, %v), want found", doc, found, err)
	}
	if doc.GetText() != "hello raft v2" || doc.GetSeq() != 3 {
		t.Fatalf("unexpected doc-1: %+v", doc)
	}

	if _, found, err := s.Get("missing"); err != nil || found {
		t.Fatalf("Get(missing) = (%v, %v), want false/nil", found, err)
	}

	batch, err := s.BatchGet([]string{"doc-2", "missing", "doc-1"})
	if err != nil {
		t.Fatalf("BatchGet error: %v", err)
	}
	if len(batch) != 2 || batch[0].GetDocId() != "doc-2" || batch[1].GetDocId() != "doc-1" {
		t.Fatalf("unexpected BatchGet result: %+v", batch)
	}

	// Delete doc-2 and a non-existent key.
	if _, err := s.Delete("doc-2"); err != nil {
		t.Fatalf("Delete(doc-2) error: %v", err)
	}
	if _, err := s.Delete("missing"); err != nil {
		t.Fatalf("Delete(missing) error: %v", err)
	}

	count, seq = s.Stats()
	if count != 1 || seq != 5 {
		t.Fatalf("Stats() after deletes = (%d, %d), want (1, 5)", count, seq)
	}
}

func TestStoreRestartPersistence(t *testing.T) {
	dir := t.TempDir()
	s1, err := Open(dir)
	if err != nil {
		t.Fatalf("Open 1 error: %v", err)
	}
	if _, err := s1.Put("k1", "v1", `{"tag":"a"}`); err != nil {
		t.Fatalf("Put error: %v", err)
	}
	if _, err := s1.Put("k2", "v2", `{"tag":"b"}`); err != nil {
		t.Fatalf("Put error: %v", err)
	}
	if err := s1.Close(); err != nil {
		t.Fatalf("Close 1 error: %v", err)
	}

	s2, err := Open(dir)
	if err != nil {
		t.Fatalf("Open 2 error: %v", err)
	}
	defer s2.Close()

	count, seq := s2.Stats()
	if count != 2 || seq != 2 {
		t.Fatalf("Stats after reopen = (%d, %d), want (2, 2)", count, seq)
	}
	doc, found, err := s2.Get("k2")
	if err != nil || !found || doc.GetText() != "v2" {
		t.Fatalf("Get(k2) after reopen = (%v, %v, %v)", doc, found, err)
	}
}

func TestStoreWALCrashRecovery(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatalf("Open error: %v", err)
	}
	if _, err := s.Put("doc-1", "persisted", `{}`); err != nil {
		t.Fatalf("Put error: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close error: %v", err)
	}

	// Simulate WAL entry written before crash (never written to bbolt) + torn tail bytes.
	walPath := filepath.Join(dir, "wal.log")
	w, _, err := OpenWAL(walPath)
	if err != nil {
		t.Fatalf("OpenWAL error: %v", err)
	}
	unflushed := &kvpb.KVWalEntry{
		Seq: 2,
		Op:  OpPut,
		Doc: &kvpb.Document{
			DocId:        "doc-2",
			Text:         "recovered from wal",
			MetadataJson: `{"recovered":true}`,
			Seq:          2,
		},
	}
	if err := w.Append(unflushed); err != nil {
		t.Fatalf("Append error: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("WAL close error: %v", err)
	}

	// Append torn bytes at tail.
	f, err := os.OpenFile(walPath, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatalf("open wal for torn write: %v", err)
	}
	_, _ = f.Write([]byte{0x00, 0x00, 0x00, 0x20, 0xde, 0xad})
	_ = f.Close()

	s2, err := Open(dir)
	if err != nil {
		t.Fatalf("Reopen after crash error: %v", err)
	}
	defer s2.Close()

	count, seq := s2.Stats()
	if count != 2 || seq != 2 {
		t.Fatalf("Stats after WAL recovery = (%d, %d), want (2, 2)", count, seq)
	}
	doc, found, err := s2.Get("doc-2")
	if err != nil || !found || doc.GetText() != "recovered from wal" {
		t.Fatalf("Get(doc-2) after recovery = (%v, %v, %v)", doc, found, err)
	}
}

func TestStoreApplyWalEntriesIdempotentAndSync(t *testing.T) {
	primary, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("open primary: %v", err)
	}
	defer primary.Close()

	replica, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("open replica: %v", err)
	}
	defer replica.Close()

	_, _ = primary.Put("d1", "text-1", `{"year":2024}`)
	_, _ = primary.Put("d2", "text-2", `{"year":2025}`)
	_, _ = primary.Put("d3", "text-3", `{"year":2026}`)
	_, _ = primary.Delete("d2")

	entries, latest, err := primary.ReadWalAfter(0)
	if err != nil {
		t.Fatalf("ReadWalAfter(0) error: %v", err)
	}
	if latest != 4 || len(entries) != 4 {
		t.Fatalf("ReadWalAfter(0) = (%d entries, latest=%d), want (4, 4)", len(entries), latest)
	}

	// Reject the entire batch before appending even its valid prefix.
	if seq, err := replica.ApplyWalEntries([]*kvpb.KVWalEntry{entries[0], entries[2]}); err == nil || seq != 0 {
		t.Fatalf("gap: seq=%d err=%v", seq, err)
	}
	if n, seq := replica.Stats(); n != 0 || seq != 0 {
		t.Fatal("gap partially committed")
	}

	// Partial sync: first 2 entries.
	appliedSeq, err := replica.ApplyWalEntries(entries[:2])
	if err != nil || appliedSeq != 2 {
		t.Fatalf("ApplyWalEntries[:2] = (%d, %v), want (2, nil)", appliedSeq, err)
	}

	// Overlapping catch-up from seq 1 (includes seq 2 which was already applied).
	after1, _, err := primary.ReadWalAfter(1)
	if err != nil || len(after1) != 3 {
		t.Fatalf("ReadWalAfter(1) = (%d entries, %v), want 3", len(after1), err)
	}
	appliedSeq, err = replica.ApplyWalEntries(after1)
	if err != nil || appliedSeq != 4 {
		t.Fatalf("ApplyWalEntries(after1) = (%d, %v), want (4, nil)", appliedSeq, err)
	}

	pCount, pSeq := primary.Stats()
	rCount, rSeq := replica.Stats()
	if pCount != rCount || pSeq != rSeq {
		t.Fatalf("replica stats (%d, %d) != primary stats (%d, %d)", rCount, rSeq, pCount, pSeq)
	}
	if _, found, _ := replica.Get("d2"); found {
		t.Fatalf("d2 should have been deleted on replica")
	}
}

func TestFilterByMetadata(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("Open error: %v", err)
	}
	defer s.Close()

	_, _ = s.Put("d1", "t1", `{"author":"Alice","year":2024,"category":"raft","tags":["consensus","go"]}`)
	_, _ = s.Put("d2", "t2", `{"author":"Bob","year":2026,"category":"kv-storage","tags":["bbolt","wal"]}`)
	_, _ = s.Put("d3", "t3", `{"author":"Alice","year":2026,"category":"vector-search"}`)
	_, _ = s.Put("d4", "t4", `invalid-json`)

	cases := []struct {
		name  string
		conds []*kvpb.FilterCondition
		want  []string
	}{
		{
			name:  "empty conditions matches all",
			conds: nil,
			want:  []string{"d1", "d2", "d3", "d4"},
		},
		{
			name:  "eq string",
			conds: []*kvpb.FilterCondition{{Field: "author", Op: "eq", Value: "Alice"}},
			want:  []string{"d1", "d3"},
		},
		{
			name:  "ne string",
			conds: []*kvpb.FilterCondition{{Field: "author", Op: "ne", Value: "Alice"}},
			want:  []string{"d2"},
		},
		{
			name:  "gte numeric",
			conds: []*kvpb.FilterCondition{{Field: "year", Op: "gte", Value: "2025"}},
			want:  []string{"d2", "d3"},
		},
		{
			name:  "gt and lt numeric",
			conds: []*kvpb.FilterCondition{{Field: "year", Op: "gt", Value: "2023"}, {Field: "year", Op: "lt", Value: "2025"}},
			want:  []string{"d1"},
		},
		{
			name:  "lte numeric",
			conds: []*kvpb.FilterCondition{{Field: "year", Op: "lte", Value: "2024"}},
			want:  []string{"d1"},
		},
		{
			name:  "contains substring",
			conds: []*kvpb.FilterCondition{{Field: "category", Op: "contains", Value: "storage"}},
			want:  []string{"d2"},
		},
		{
			name:  "contains array element",
			conds: []*kvpb.FilterCondition{{Field: "tags", Op: "contains", Value: "consensus"}},
			want:  []string{"d1"},
		},
		{
			name: "multi-condition AND",
			conds: []*kvpb.FilterCondition{
				{Field: "author", Op: "eq", Value: "Alice"},
				{Field: "year", Op: "gte", Value: "2026"},
			},
			want: []string{"d3"},
		},
		{
			name:  "missing field",
			conds: []*kvpb.FilterCondition{{Field: "nonexistent", Op: "eq", Value: "x"}},
			want:  nil,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := s.FilterByMetadata(tc.conds)
			if err != nil {
				t.Fatalf("FilterByMetadata error: %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("got %v, want %v", got, tc.want)
			}
		})
	}
}
