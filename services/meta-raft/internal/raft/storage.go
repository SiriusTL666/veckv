package raft

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"

	"veckv/gen/go/metapb"
)

const (
	metaMagic = uint32(0x564B524D) // "VKRM" (VecKV Raft Meta)
	walMagic  = uint32(0x564B574C) // "VKWL" (VecKV WAL)

	recAppendEntry byte = 1
	recTruncate    byte = 2

	walHeaderSize = 1 + 8 + 8 + 4 // type(1) + index(8) + term(8) + payloadLen(4) = 21 bytes
	crcSize       = 4
)

// Storage manages crash-safe durable Raft persistence inside DataDir:
//   - raft_meta.bin:    atomic hard state (currentTerm, votedFor, snapshotLastIndex/Term, CRC32)
//   - raft_entries.wal: binary append-only WAL with per-frame CRC32-IEEE checksums & torn-write recovery
//   - raft_snapshot.bin: atomic state-machine snapshot bytes
type Storage struct {
	mu           sync.Mutex
	dir          string
	metaPath     string
	walPath      string
	snapshotPath string
	walFile      *os.File
}

// NewStorage creates or opens a durable Raft storage directory.
func NewStorage(dir string) (*Storage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create raft data dir: %w", err)
	}
	return &Storage{
		dir:          dir,
		metaPath:     filepath.Join(dir, "raft_meta.bin"),
		walPath:      filepath.Join(dir, "raft_entries.wal"),
		snapshotPath: filepath.Join(dir, "raft_snapshot.bin"),
	}, nil
}

// Close closes the open append-only WAL file descriptor cleanly.
func (s *Storage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.walFile != nil {
		err := s.walFile.Close()
		s.walFile = nil
		return err
	}
	return nil
}

// SaveHardState atomically persists (currentTerm, votedFor, snapshotLastIndex, snapshotLastTerm)
// with a trailing CRC32 checksum via tmp -> fsync -> rename.
func (s *Storage) SaveHardState(term uint64, votedFor string, snapIdx, snapTerm uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.saveHardStateLocked(term, votedFor, snapIdx, snapTerm)
}

func (s *Storage) saveHardStateLocked(term uint64, votedFor string, snapIdx, snapTerm uint64) error {
	vfBytes := []byte(votedFor)
	bodyLen := 4 + 8 + 8 + 8 + 4 + len(vfBytes)
	buf := make([]byte, bodyLen+crcSize)

	off := 0
	binary.BigEndian.PutUint32(buf[off:], metaMagic)
	off += 4
	binary.BigEndian.PutUint64(buf[off:], term)
	off += 8
	binary.BigEndian.PutUint64(buf[off:], snapIdx)
	off += 8
	binary.BigEndian.PutUint64(buf[off:], snapTerm)
	off += 8
	binary.BigEndian.PutUint32(buf[off:], uint32(len(vfBytes)))
	off += 4
	copy(buf[off:], vfBytes)
	off += len(vfBytes)

	checksum := crc32.ChecksumIEEE(buf[:off])
	binary.BigEndian.PutUint32(buf[off:], checksum)

	return atomicWriteFile(s.metaPath, buf)
}

// AppendEntries appends new Raft log entries incrementally to the append-only WAL
// (each record protected by CRC32-IEEE) and fsyncs once per batch.
func (s *Storage) AppendEntries(entries []*metapb.RaftLogEntry) error {
	if len(entries) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.ensureWALOpenLocked(); err != nil {
		return err
	}

	for _, e := range entries {
		frame := encodeWALFrame(recAppendEntry, e.Index, e.Term, e.Command)
		if _, err := s.walFile.Write(frame); err != nil {
			return fmt.Errorf("wal write entry %d: %w", e.Index, err)
		}
	}
	return s.walFile.Sync()
}

// AppendTruncate records a conflict truncation point (removing entries with index >= fromIndex)
// in the append-only WAL and fsyncs.
func (s *Storage) AppendTruncate(fromIndex uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.ensureWALOpenLocked(); err != nil {
		return err
	}
	frame := encodeWALFrame(recTruncate, fromIndex, 0, nil)
	if _, err := s.walFile.Write(frame); err != nil {
		return fmt.Errorf("wal write truncate %d: %w", fromIndex, err)
	}
	return s.walFile.Sync()
}

// RewriteState atomically rewrites the compacted WAL (log[1:] after sentinel) and hard state.
// Used during snapshot compaction and InstallSnapshot.
func (s *Storage) RewriteState(term uint64, votedFor string, snapIdx, snapTerm uint64, log []*metapb.RaftLogEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.walFile != nil {
		_ = s.walFile.Close()
		s.walFile = nil
	}

	tmpPath := s.walPath + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("create compacted wal: %w", err)
	}

	var magicBuf [4]byte
	binary.BigEndian.PutUint32(magicBuf[:], walMagic)
	if _, err := f.Write(magicBuf[:]); err != nil {
		_ = f.Close()
		return err
	}

	// Skip sentinel log[0]
	for i := 1; i < len(log); i++ {
		e := log[i]
		frame := encodeWALFrame(recAppendEntry, e.Index, e.Term, e.Command)
		if _, err := f.Write(frame); err != nil {
			_ = f.Close()
			return err
		}
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, s.walPath); err != nil {
		return err
	}

	return s.saveHardStateLocked(term, votedFor, snapIdx, snapTerm)
}

// LoadState restores hard state and replays all valid CRC32-verified frames from the WAL.
// If a torn/corrupted frame is detected at the tail (e.g., mid-write crash), it automatically
// truncates the WAL to the last valid byte offset and recovers all prior committed records.
func (s *Storage) LoadState() (term uint64, votedFor string, snapIdx, snapTerm uint64, log []*metapb.RaftLogEntry, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// 1. Load hard state
	metaRaw, readErr := os.ReadFile(s.metaPath)
	if readErr != nil {
		if !os.IsNotExist(readErr) {
			return 0, "", 0, 0, nil, fmt.Errorf("read raft meta: %w", readErr)
		}
	} else {
		term, votedFor, snapIdx, snapTerm, err = decodeHardState(metaRaw)
		if err != nil {
			return 0, "", 0, 0, nil, err
		}
	}

	entries := []*metapb.RaftLogEntry{{Index: snapIdx, Term: snapTerm}}

	// 2. Replay append-only WAL frames with strict CRC32 verification
	walRaw, walErr := os.ReadFile(s.walPath)
	if walErr != nil {
		if os.IsNotExist(walErr) {
			return term, votedFor, snapIdx, snapTerm, entries, nil
		}
		return 0, "", 0, 0, nil, fmt.Errorf("read wal: %w", walErr)
	}

	if len(walRaw) < 4 {
		// Empty or torn header: repair by truncating
		_ = os.Remove(s.walPath)
		return term, votedFor, snapIdx, snapTerm, entries, nil
	}
	if binary.BigEndian.Uint32(walRaw[:4]) != walMagic {
		return 0, "", 0, 0, nil, errors.New("corrupt wal magic header")
	}

	validOffset := 4
	pos := 4
	for pos < len(walRaw) {
		if pos+walHeaderSize+crcSize > len(walRaw) {
			// Torn tail header: stop and truncate at validOffset
			break
		}
		recType := walRaw[pos]
		idx := binary.BigEndian.Uint64(walRaw[pos+1 : pos+9])
		recTerm := binary.BigEndian.Uint64(walRaw[pos+9 : pos+17])
		payloadLen := binary.BigEndian.Uint32(walRaw[pos+17 : pos+21])

		frameEnd := pos + walHeaderSize + int(payloadLen) + crcSize
		if frameEnd > len(walRaw) || frameEnd < pos {
			// Torn tail payload: stop and truncate at validOffset
			break
		}

		expectedCRC := binary.BigEndian.Uint32(walRaw[frameEnd-crcSize : frameEnd])
		actualCRC := crc32.ChecksumIEEE(walRaw[pos : frameEnd-crcSize])
		if actualCRC != expectedCRC {
			// Checksum mismatch at tail: torn/corrupted write detected -> truncate tail
			break
		}

		payload := walRaw[pos+walHeaderSize : frameEnd-crcSize]
		switch recType {
		case recAppendEntry:
			if idx > snapIdx {
				var cmdCopy []byte
				if len(payload) > 0 {
					cmdCopy = append([]byte(nil), payload...)
				}
				// Ensure contiguous replacement if idx already exists
				slicePos := int(idx - snapIdx)
				if slicePos < len(entries) {
					entries = entries[:slicePos]
				}
				if slicePos == len(entries) {
					entries = append(entries, &metapb.RaftLogEntry{
						Index:   idx,
						Term:    recTerm,
						Command: cmdCopy,
					})
				}
			}
		case recTruncate:
			if idx <= snapIdx {
				entries = entries[:1]
			} else {
				slicePos := int(idx - snapIdx)
				if slicePos < len(entries) {
					entries = entries[:slicePos]
				}
			}
		default:
			// Unknown frame type treated as corruption boundary
			frameEnd = pos
		}

		if frameEnd == pos {
			break
		}
		pos = frameEnd
		validOffset = pos
	}

	// Self-heal torn WAL tail on disk so subsequent appends start cleanly
	if validOffset < len(walRaw) {
		if trErr := os.Truncate(s.walPath, int64(validOffset)); trErr != nil {
			return 0, "", 0, 0, nil, fmt.Errorf("truncate torn wal tail: %w", trErr)
		}
	}

	return term, votedFor, snapIdx, snapTerm, entries, nil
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

// WALPath returns the path to the binary WAL file (useful for crash-recovery testing).
func (s *Storage) WALPath() string {
	return s.walPath
}

// ==================== Internal Encoding Helpers ====================

func (s *Storage) ensureWALOpenLocked() error {
	if s.walFile != nil {
		return nil
	}
	info, statErr := os.Stat(s.walPath)
	needHeader := os.IsNotExist(statErr) || (statErr == nil && info.Size() == 0)

	f, err := os.OpenFile(s.walPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("open wal: %w", err)
	}
	if needHeader {
		var magicBuf [4]byte
		binary.BigEndian.PutUint32(magicBuf[:], walMagic)
		if _, err := f.Write(magicBuf[:]); err != nil {
			_ = f.Close()
			return err
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return err
		}
	}
	s.walFile = f
	return nil
}

func encodeWALFrame(recType byte, index, term uint64, payload []byte) []byte {
	frame := make([]byte, walHeaderSize+len(payload)+crcSize)
	frame[0] = recType
	binary.BigEndian.PutUint64(frame[1:9], index)
	binary.BigEndian.PutUint64(frame[9:17], term)
	binary.BigEndian.PutUint32(frame[17:21], uint32(len(payload)))
	copy(frame[21:21+len(payload)], payload)
	crc := crc32.ChecksumIEEE(frame[:walHeaderSize+len(payload)])
	binary.BigEndian.PutUint32(frame[walHeaderSize+len(payload):], crc)
	return frame
}

func decodeHardState(raw []byte) (term uint64, votedFor string, snapIdx, snapTerm uint64, err error) {
	minSize := 4 + 8 + 8 + 8 + 4 + crcSize
	if len(raw) < minSize {
		return 0, "", 0, 0, io.ErrUnexpectedEOF
	}
	expectedCRC := binary.BigEndian.Uint32(raw[len(raw)-crcSize:])
	actualCRC := crc32.ChecksumIEEE(raw[:len(raw)-crcSize])
	if actualCRC != expectedCRC {
		return 0, "", 0, 0, errors.New("corrupt raft meta checksum")
	}
	if binary.BigEndian.Uint32(raw[0:4]) != metaMagic {
		return 0, "", 0, 0, errors.New("corrupt raft meta magic")
	}
	term = binary.BigEndian.Uint64(raw[4:12])
	snapIdx = binary.BigEndian.Uint64(raw[12:20])
	snapTerm = binary.BigEndian.Uint64(raw[20:28])
	vfLen := int(binary.BigEndian.Uint32(raw[28:32]))
	if 32+vfLen+crcSize != len(raw) {
		return 0, "", 0, 0, errors.New("corrupt raft meta length")
	}
	votedFor = string(raw[32 : 32+vfLen])
	return term, votedFor, snapIdx, snapTerm, nil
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
