package raft

import (
	"os"
	"path/filepath"
	"testing"

	"veckv/gen/go/metapb"
)

type noopSM struct{}

func (noopSM) Apply([]byte) ([]byte, error) { return nil, nil }
func (noopSM) Snapshot() ([]byte, error)    { return []byte(`{}`), nil }
func (noopSM) Restore([]byte) error         { return nil }

func TestWALBinaryCRC32AndTornWriteRecovery(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "wal")
	st, err := NewStorage(dir)
	if err != nil {
		t.Fatalf("NewStorage: %v", err)
	}

	if err := st.SaveHardState(2, "meta-1", 0, 0); err != nil {
		t.Fatalf("SaveHardState: %v", err)
	}
	if err := st.AppendEntries([]*metapb.RaftLogEntry{
		{Index: 1, Term: 1, Command: []byte("cmd-1")},
		{Index: 2, Term: 2, Command: []byte("cmd-2")},
		{Index: 3, Term: 2, Command: []byte("cmd-3-will-truncate")},
	}); err != nil {
		t.Fatalf("AppendEntries: %v", err)
	}
	// Record conflict truncation at index 3 and append replacement entry 3 in term 3
	if err := st.AppendTruncate(3); err != nil {
		t.Fatalf("AppendTruncate: %v", err)
	}
	if err := st.AppendEntries([]*metapb.RaftLogEntry{
		{Index: 3, Term: 3, Command: []byte("cmd-3-replaced")},
	}); err != nil {
		t.Fatalf("AppendEntries replacement: %v", err)
	}
	if err := st.SaveSnapshot([]byte(`{"ok":true}`)); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	_ = st.Close()

	// Simulate mid-write crash / power loss by appending corrupted partial bytes to WAL tail
	f, err := os.OpenFile(st.WALPath(), os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open wal for corruption injection: %v", err)
	}
	_, _ = f.Write([]byte{0x01, 0x00, 0x00, 0xDE, 0xAD, 0xBE, 0xEF, 0x99})
	_ = f.Close()

	// Re-open storage: LoadState MUST detect CRC32 mismatch, self-heal tail, and recover all 3 valid entries
	st2, err := NewStorage(dir)
	if err != nil {
		t.Fatalf("reopen NewStorage: %v", err)
	}
	defer st2.Close()

	term, votedFor, snapIdx, snapTerm, loaded, err := st2.LoadState()
	if err != nil {
		t.Fatalf("LoadState after torn tail: %v", err)
	}
	if term != 2 || votedFor != "meta-1" || snapIdx != 0 || snapTerm != 0 || len(loaded) != 4 {
		t.Fatalf("unexpected recovered state: term=%d votedFor=%q snap=(%d,%d) len=%d", term, votedFor, snapIdx, snapTerm, len(loaded))
	}
	if string(loaded[2].Command) != "cmd-2" || string(loaded[3].Command) != "cmd-3-replaced" || loaded[3].Term != 3 {
		t.Fatalf("unexpected recovered entries: e2=%q e3=%q(term=%d)", loaded[2].Command, loaded[3].Command, loaded[3].Term)
	}
	snap, err := st2.LoadSnapshot()
	if err != nil || string(snap) != `{"ok":true}` {
		t.Fatalf("unexpected snapshot: %q err=%v", snap, err)
	}
}

func TestRequestVoteRejectsStaleLog(t *testing.T) {
	n, err := NewNode(Config{
		NodeID:        "meta-1",
		AdvertiseAddr: "127.0.0.1:5001",
		Peers:         map[string]string{"meta-1": "127.0.0.1:5001", "meta-2": "127.0.0.1:5002"},
		DataDir:       t.TempDir(),
	}, noopSM{}, NewGRPCTransport(), nil)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer n.Stop()

	n.mu.Lock()
	n.currentTerm = 3
	n.log = append(n.log,
		&metapb.RaftLogEntry{Index: 1, Term: 2, Command: []byte("a")},
		&metapb.RaftLogEntry{Index: 2, Term: 3, Command: []byte("b")},
	)
	n.mu.Unlock()

	// Candidate with higher term 4 but older lastLogTerm=2 MUST be rejected (Raft §5.4.1)
	resp := n.HandleRequestVote(&metapb.RequestVoteRequest{
		Term:         4,
		CandidateId:  "meta-2",
		LastLogIndex: 10,
		LastLogTerm:  2,
	})
	if resp.VoteGranted {
		t.Fatalf("expected vote rejected for stale lastLogTerm")
	}
	if resp.Term != 4 {
		t.Fatalf("expected receiver term updated to 4, got %d", resp.Term)
	}

	// Candidate with same term=3 and longer log (index=3) at term 4 MUST be granted
	resp2 := n.HandleRequestVote(&metapb.RequestVoteRequest{
		Term:         4,
		CandidateId:  "meta-2",
		LastLogIndex: 3,
		LastLogTerm:  3,
	})
	if !resp2.VoteGranted {
		t.Fatalf("expected vote granted for up-to-date candidate")
	}
}

func TestAppendEntriesDoesNotClobberValidNewerEntries(t *testing.T) {
	n, err := NewNode(Config{
		NodeID:        "meta-2",
		AdvertiseAddr: "127.0.0.1:5002",
		Peers:         map[string]string{"meta-1": "127.0.0.1:5001", "meta-2": "127.0.0.1:5002"},
		DataDir:       t.TempDir(),
	}, noopSM{}, NewGRPCTransport(), nil)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer n.Stop()

	r1 := n.HandleAppendEntries(&metapb.AppendEntriesRequest{
		Term:         1,
		LeaderId:     "meta-1",
		LeaderAddr:   "127.0.0.1:5001",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		Entries: []*metapb.RaftLogEntry{
			{Index: 1, Term: 1, Command: []byte("1")},
			{Index: 2, Term: 1, Command: []byte("2")},
			{Index: 3, Term: 1, Command: []byte("3")},
		},
		LeaderCommit: 3,
	})
	if !r1.Success {
		t.Fatalf("initial AppendEntries failed")
	}

	// Out-of-order delayed AppendEntries with only entry 1 MUST NOT truncate entries 2 and 3
	r2 := n.HandleAppendEntries(&metapb.AppendEntriesRequest{
		Term:         1,
		LeaderId:     "meta-1",
		LeaderAddr:   "127.0.0.1:5001",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		Entries: []*metapb.RaftLogEntry{
			{Index: 1, Term: 1, Command: []byte("1")},
		},
		LeaderCommit: 1,
	})
	if !r2.Success {
		t.Fatalf("stale AppendEntries failed")
	}
	if n.Status().LogLength != 3 || n.Status().CommitIndex != 3 {
		t.Fatalf("stale AppendEntries corrupted log or commitIndex: status=%+v", n.Status())
	}
}
