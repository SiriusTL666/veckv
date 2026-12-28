package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"go.etcd.io/bbolt"
	"google.golang.org/protobuf/proto"

	"veckv/gen/go/kvpb"
)

const (
	OpPut    = "PUT"
	OpDelete = "DELETE"
)

var (
	bucketDocs = []byte("docs")
	bucketMeta = []byte("meta")
	keyLastSeq = []byte("last_seq")
)

// Store provides persistent KV storage backed by bbolt and an append-only WAL.
type Store struct {
	mu       sync.RWMutex
	db       *bbolt.DB
	wal      *WAL
	lastSeq  uint64
	docCount uint64
}

// Open initializes bbolt and the WAL in dataDir, replaying any unapplied WAL entries.
func Open(dataDir string) (*Store, error) {
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, fmt.Errorf("create data dir %s: %w", dataDir, err)
	}

	dbPath := filepath.Join(dataDir, "kv.db")
	db, err := bbolt.Open(dbPath, 0644, &bbolt.Options{Timeout: 3 * time.Second})
	if err != nil {
		return nil, fmt.Errorf("open bbolt %s: %w", dbPath, err)
	}

	var lastSeq, docCount uint64
	err = db.Update(func(tx *bbolt.Tx) error {
		docsB, err := tx.CreateBucketIfNotExists(bucketDocs)
		if err != nil {
			return err
		}
		metaB, err := tx.CreateBucketIfNotExists(bucketMeta)
		if err != nil {
			return err
		}
		if raw := metaB.Get(keyLastSeq); len(raw) == 8 {
			lastSeq = binary.BigEndian.Uint64(raw)
		}
		docCount = uint64(docsB.Stats().KeyN)
		return nil
	})
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init buckets: %w", err)
	}

	walPath := filepath.Join(dataDir, "wal.log")
	wal, entries, err := OpenWAL(walPath)
	if err != nil {
		_ = db.Close()
		return nil, err
	}

	store := &Store{
		db:       db,
		wal:      wal,
		lastSeq:  lastSeq,
		docCount: docCount,
	}

	if err := store.replayUnapplied(entries); err != nil {
		_ = wal.Close()
		_ = db.Close()
		return nil, fmt.Errorf("replay wal: %w", err)
	}

	return store, nil
}

// Close closes the WAL and bbolt database.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	var errs []error
	if s.wal != nil {
		if err := s.wal.Close(); err != nil {
			errs = append(errs, err)
		}
		s.wal = nil
	}
	if s.db != nil {
		if err := s.db.Close(); err != nil {
			errs = append(errs, err)
		}
		s.db = nil
	}
	return errors.Join(errs...)
}

// Put writes or updates a document, persisting to WAL before bbolt.
func (s *Store) Put(docID, text, metadataJSON string) (*kvpb.KVWalEntry, error) {
	if docID == "" {
		return nil, errors.New("doc_id must not be empty")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	seq := s.lastSeq + 1
	doc := &kvpb.Document{
		DocId:        docID,
		Text:         text,
		MetadataJson: metadataJSON,
		UpdatedAtMs:  time.Now().UnixMilli(),
		Seq:          seq,
	}
	entry := &kvpb.KVWalEntry{
		Seq: seq,
		Op:  OpPut,
		Doc: doc,
	}

	if err := s.wal.Append(entry); err != nil {
		return nil, err
	}
	if err := s.applyBatchToDB([]*kvpb.KVWalEntry{entry}); err != nil {
		return nil, err
	}
	return proto.Clone(entry).(*kvpb.KVWalEntry), nil
}

// Delete removes a document by docID, persisting to WAL before bbolt.
func (s *Store) Delete(docID string) (*kvpb.KVWalEntry, error) {
	if docID == "" {
		return nil, errors.New("doc_id must not be empty")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	seq := s.lastSeq + 1
	entry := &kvpb.KVWalEntry{
		Seq: seq,
		Op:  OpDelete,
		Doc: &kvpb.Document{
			DocId:       docID,
			UpdatedAtMs: time.Now().UnixMilli(),
			Seq:         seq,
		},
	}

	if err := s.wal.Append(entry); err != nil {
		return nil, err
	}
	if err := s.applyBatchToDB([]*kvpb.KVWalEntry{entry}); err != nil {
		return nil, err
	}
	return proto.Clone(entry).(*kvpb.KVWalEntry), nil
}

// ApplyWalEntries idempotently appends and applies entries from a primary or SyncFromSeq.
func (s *Store) ApplyWalEntries(entries []*kvpb.KVWalEntry) (uint64, error) {
	if len(entries) == 0 {
		s.mu.RLock()
		seq := s.lastSeq
		s.mu.RUnlock()
		return seq, nil
	}

	sorted := make([]*kvpb.KVWalEntry, 0, len(entries))
	for _, e := range entries {
		if e != nil {
			sorted = append(sorted, proto.Clone(e).(*kvpb.KVWalEntry))
		}
	}
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].GetSeq() < sorted[j].GetSeq()
	})

	s.mu.Lock()
	defer s.mu.Unlock()

	pending := make([]*kvpb.KVWalEntry, 0, len(sorted))
	expectedMax := s.lastSeq
	for _, e := range sorted {
		if e.GetSeq() <= expectedMax {
			continue
		}
		if e.GetSeq() != expectedMax+1 {
			return s.lastSeq, fmt.Errorf("WAL gap: expected %d, got %d", expectedMax+1, e.GetSeq())
		}
		pending = append(pending, e)
		expectedMax = e.GetSeq()
	}
	if len(pending) == 0 {
		return s.lastSeq, nil
	}

	if err := s.wal.AppendBatch(pending); err != nil {
		return s.lastSeq, err
	}
	if err := s.applyBatchToDB(pending); err != nil {
		return s.lastSeq, err
	}
	return s.lastSeq, nil
}

// Get retrieves a single document by docID.
func (s *Store) Get(docID string) (*kvpb.Document, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var doc *kvpb.Document
	err := s.db.View(func(tx *bbolt.Tx) error {
		b := tx.Bucket(bucketDocs)
		raw := b.Get([]byte(docID))
		if raw == nil {
			return nil
		}
		d := &kvpb.Document{}
		if err := proto.Unmarshal(raw, d); err != nil {
			return err
		}
		doc = d
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	if doc == nil {
		return nil, false, nil
	}
	return doc, true, nil
}

// BatchGet retrieves multiple documents by docIDs, skipping missing ones.
func (s *Store) BatchGet(docIDs []string) ([]*kvpb.Document, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	docs := make([]*kvpb.Document, 0, len(docIDs))
	err := s.db.View(func(tx *bbolt.Tx) error {
		b := tx.Bucket(bucketDocs)
		for _, id := range docIDs {
			raw := b.Get([]byte(id))
			if raw == nil {
				continue
			}
			d := &kvpb.Document{}
			if err := proto.Unmarshal(raw, d); err != nil {
				return err
			}
			docs = append(docs, d)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return docs, nil
}

// FilterByMetadata scans stored documents and returns sorted doc_ids matching all conditions.
func (s *Store) FilterByMetadata(conditions []*kvpb.FilterCondition) ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var matched []string
	err := s.db.View(func(tx *bbolt.Tx) error {
		b := tx.Bucket(bucketDocs)
		return b.ForEach(func(k, v []byte) error {
			d := &kvpb.Document{}
			if err := proto.Unmarshal(v, d); err != nil {
				return err
			}
			if MatchConditions(d.GetMetadataJson(), conditions) {
				matched = append(matched, d.GetDocId())
			}
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(matched)
	return matched, nil
}

// ReadWalAfter returns all WAL entries with seq > fromSeq and the current lastSeq.
func (s *Store) ReadWalAfter(fromSeq uint64) ([]*kvpb.KVWalEntry, uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if fromSeq >= s.lastSeq {
		return nil, s.lastSeq, nil
	}
	entries, err := s.wal.ReadAfter(fromSeq)
	if err != nil {
		return nil, s.lastSeq, err
	}
	return entries, s.lastSeq, nil
}

// Stats returns current document count and last applied sequence number.
func (s *Store) Stats() (docCount uint64, lastSeq uint64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.docCount, s.lastSeq
}

func (s *Store) replayUnapplied(entries []*kvpb.KVWalEntry) error {
	var pending []*kvpb.KVWalEntry
	for _, e := range entries {
		if e != nil && e.GetSeq() > s.lastSeq {
			pending = append(pending, e)
		}
	}
	if len(pending) == 0 {
		return nil
	}
	sort.Slice(pending, func(i, j int) bool {
		return pending[i].GetSeq() < pending[j].GetSeq()
	})
	return s.applyBatchToDB(pending)
}

func (s *Store) applyBatchToDB(entries []*kvpb.KVWalEntry) error {
	if len(entries) == 0 {
		return nil
	}

	var newLastSeq = s.lastSeq
	var newDocCount = s.docCount

	err := s.db.Update(func(tx *bbolt.Tx) error {
		docsB := tx.Bucket(bucketDocs)
		metaB := tx.Bucket(bucketMeta)

		for _, entry := range entries {
			if entry == nil || entry.GetSeq() <= newLastSeq {
				continue
			}
			doc := entry.GetDoc()
			if doc == nil || doc.GetDocId() == "" {
				return errors.New("wal entry missing doc or doc_id")
			}
			key := []byte(doc.GetDocId())
			existed := docsB.Get(key) != nil

			switch entry.GetOp() {
			case OpPut:
				raw, err := proto.Marshal(doc)
				if err != nil {
					return fmt.Errorf("marshal doc %s: %w", doc.GetDocId(), err)
				}
				if err := docsB.Put(key, raw); err != nil {
					return err
				}
				if !existed {
					newDocCount++
				}
			case OpDelete:
				if existed {
					if err := docsB.Delete(key); err != nil {
						return err
					}
					if newDocCount > 0 {
						newDocCount--
					}
				}
			default:
				return fmt.Errorf("unknown wal op %q", entry.GetOp())
			}

			newLastSeq = entry.GetSeq()
		}

		var seqBuf [8]byte
		binary.BigEndian.PutUint64(seqBuf[:], newLastSeq)
		return metaB.Put(keyLastSeq, seqBuf[:])
	})
	if err != nil {
		return err
	}

	s.lastSeq = newLastSeq
	s.docCount = newDocCount
	return nil
}
