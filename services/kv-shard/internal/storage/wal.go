package storage

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"

	"google.golang.org/protobuf/proto"

	"veckv/gen/go/kvpb"
)

const walHeaderSize = 8 // 4-byte payloadLen + 4-byte crc32

// WAL is an append-only binary framed write-ahead log for KVWalEntry records.
// Frame format: [4-byte big-endian length][4-byte big-endian CRC32][protobuf KVWalEntry].
type WAL struct {
	path string
	file *os.File
}

// OpenWAL opens or creates a WAL file, scans all valid entries, and truncates any torn tail record.
func OpenWAL(path string) (*WAL, []*kvpb.KVWalEntry, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, nil, fmt.Errorf("open wal %s: %w", path, err)
	}

	entries, validOffset, err := scanWAL(file)
	if err != nil {
		_ = file.Close()
		return nil, nil, fmt.Errorf("scan wal %s: %w", path, err)
	}

	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, nil, fmt.Errorf("stat wal %s: %w", path, err)
	}
	if info.Size() != validOffset {
		if err := file.Truncate(validOffset); err != nil {
			_ = file.Close()
			return nil, nil, fmt.Errorf("truncate torn tail in %s: %w", path, err)
		}
	}
	if _, err := file.Seek(validOffset, io.SeekStart); err != nil {
		_ = file.Close()
		return nil, nil, fmt.Errorf("seek wal %s: %w", path, err)
	}

	return &WAL{path: path, file: file}, entries, nil
}

// Append writes a single entry to the WAL and fsyncs to disk.
func (w *WAL) Append(entry *kvpb.KVWalEntry) error {
	return w.AppendBatch([]*kvpb.KVWalEntry{entry})
}

// AppendBatch writes multiple entries to the WAL and fsyncs once.
func (w *WAL) AppendBatch(entries []*kvpb.KVWalEntry) error {
	if len(entries) == 0 {
		return nil
	}
	for _, entry := range entries {
		if entry == nil {
			continue
		}
		frame, err := encodeFrame(entry)
		if err != nil {
			return err
		}
		if _, err := w.file.Write(frame); err != nil {
			return fmt.Errorf("write wal frame: %w", err)
		}
	}
	if err := w.file.Sync(); err != nil {
		return fmt.Errorf("sync wal: %w", err)
	}
	return nil
}

// ReadAfter opens the WAL read-only and returns all entries with seq > fromSeq.
func (w *WAL) ReadAfter(fromSeq uint64) ([]*kvpb.KVWalEntry, error) {
	file, err := os.Open(w.path)
	if err != nil {
		return nil, fmt.Errorf("open wal read-only %s: %w", w.path, err)
	}
	defer file.Close()

	entries, _, err := scanWAL(file)
	if err != nil {
		return nil, err
	}

	out := make([]*kvpb.KVWalEntry, 0)
	for _, e := range entries {
		if e.GetSeq() > fromSeq {
			out = append(out, e)
		}
	}
	return out, nil
}

// Close closes the underlying WAL file.
func (w *WAL) Close() error {
	if w.file == nil {
		return nil
	}
	err := w.file.Close()
	w.file = nil
	return err
}

func encodeFrame(entry *kvpb.KVWalEntry) ([]byte, error) {
	payload, err := proto.Marshal(entry)
	if err != nil {
		return nil, fmt.Errorf("marshal wal entry: %w", err)
	}
	frame := make([]byte, walHeaderSize+len(payload))
	binary.BigEndian.PutUint32(frame[0:4], uint32(len(payload)))
	binary.BigEndian.PutUint32(frame[4:8], crc32.ChecksumIEEE(payload))
	copy(frame[walHeaderSize:], payload)
	return frame, nil
}

func scanWAL(r io.Reader) ([]*kvpb.KVWalEntry, int64, error) {
	var entries []*kvpb.KVWalEntry
	var offset int64
	header := make([]byte, walHeaderSize)

	for {
		_, err := io.ReadFull(r, header)
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			// Clean EOF or torn header at tail: stop at last valid offset.
			return entries, offset, nil
		}
		if err != nil {
			return nil, offset, err
		}

		payloadLen := binary.BigEndian.Uint32(header[0:4])
		expectedCRC := binary.BigEndian.Uint32(header[4:8])
		if payloadLen == 0 {
			return entries, offset, nil
		}

		payload := make([]byte, payloadLen)
		if _, err := io.ReadFull(r, payload); err != nil {
			// Torn payload at tail: stop at last valid offset.
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return entries, offset, nil
			}
			return nil, offset, err
		}

		if crc32.ChecksumIEEE(payload) != expectedCRC {
			// Corrupted tail frame: truncate at last valid offset.
			return entries, offset, nil
		}

		entry := &kvpb.KVWalEntry{}
		if err := proto.Unmarshal(payload, entry); err != nil {
			return entries, offset, nil
		}

		entries = append(entries, entry)
		offset += int64(walHeaderSize) + int64(payloadLen)
	}
}
