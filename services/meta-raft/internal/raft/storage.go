package raft

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"veckv/gen/go/metapb"
)

// PersistedState holds all Raft durable state written atomically to disk before
// responding to RPCs (Raft paper Figure 2: currentTerm, votedFor, log[], plus snapshot metadata).
type PersistedState struct {
	CurrentTerm       uint64      `json:"current_term"`
	VotedFor          string      `json:"voted_for"`
	SnapshotLastIndex uint64      `json:"snapshot_last_index"`
	SnapshotLastTerm  uint64      `json:"snapshot_last_term"`
	Log               []LogRecord `json:"log"`
}

// LogRecord is the JSON-serializable form of metapb.RaftLogEntry.
type LogRecord struct {
	Index   uint64 `json:"index"`
	Term    uint64 `json:"term"`
	Command []byte `json:"command,omitempty"`
}

// Storage manages durable WAL state and snapshot persistence inside DataDir.
type Storage struct {
	mu           sync.Mutex
	dir          string
	statePath    string
	snapshotPath string
}

// NewStorage creates or opens a durable Raft storage directory.
func NewStorage(dir string) (*Storage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create raft data dir: %w", err)
	}
	return &Storage{
		dir:          dir,
		statePath:    filepath.Join(dir, "raft_state.wal.json"),
		snapshotPath: filepath.Join(dir, "raft_snapshot.bin"),
	}, nil
}

// SaveState atomically persists Raft metadata and WAL entries via write -> fsync -> rename.
func (s *Storage) SaveState(term uint64, votedFor string, snapIdx, snapTerm uint64, log []*metapb.RaftLogEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	records := make([]LogRecord, len(log))
	for i, e := range log {
		var cmdCopy []byte
		if len(e.Command) > 0 {
			cmdCopy = append([]byte(nil), e.Command...)
		}
		records[i] = LogRecord{
			Index:   e.Index,
			Term:    e.Term,
			Command: cmdCopy,
		}
	}

	ps := PersistedState{
		CurrentTerm:       term,
		VotedFor:          votedFor,
		SnapshotLastIndex: snapIdx,
		SnapshotLastTerm:  snapTerm,
		Log:               records,
	}
	raw, err := json.Marshal(ps)
	if err != nil {
		return fmt.Errorf("marshal raft state: %w", err)
	}
	return atomicWriteFile(s.statePath, raw)
}

// LoadState restores Raft state from disk. Returns empty default state if first boot.
func (s *Storage) LoadState() (term uint64, votedFor string, snapIdx, snapTerm uint64, log []*metapb.RaftLogEntry, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	raw, readErr := os.ReadFile(s.statePath)
	if readErr != nil {
		if os.IsNotExist(readErr) {
			return 0, "", 0, 0, []*metapb.RaftLogEntry{{Index: 0, Term: 0}}, nil
		}
		return 0, "", 0, 0, nil, fmt.Errorf("read raft state: %w", readErr)
	}

	var ps PersistedState
	if err := json.Unmarshal(raw, &ps); err != nil {
		return 0, "", 0, 0, nil, fmt.Errorf("unmarshal raft state: %w", err)
	}

	entries := make([]*metapb.RaftLogEntry, len(ps.Log))
	for i, r := range ps.Log {
		entries[i] = &metapb.RaftLogEntry{
			Index:   r.Index,
			Term:    r.Term,
			Command: r.Command,
		}
	}
	if len(entries) == 0 {
		entries = []*metapb.RaftLogEntry{{Index: ps.SnapshotLastIndex, Term: ps.SnapshotLastTerm}}
	}
	return ps.CurrentTerm, ps.VotedFor, ps.SnapshotLastIndex, ps.SnapshotLastTerm, entries, nil
}

// SaveSnapshot atomically writes opaque state-machine snapshot bytes to disk.
func (s *Storage) SaveSnapshot(data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return atomicWriteFile(s.snapshotPath, data)
}

// LoadSnapshot reads the latest state-machine snapshot from disk, or nil if none exists.
func (s *Storage) LoadSnapshot() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	raw, err := os.ReadFile(s.snapshotPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read raft snapshot: %w", err)
	}
	return raw, nil
}

func atomicWriteFile(target string, data []byte) error {
	tmp := target + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, target)
}
