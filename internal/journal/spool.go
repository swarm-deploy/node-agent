package journal

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/google/uuid"
	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/v1"
	bolt "go.etcd.io/bbolt"
	"google.golang.org/protobuf/proto"
)

const (
	spoolFileMode    = 0o600
	encodedUint64Len = 8
	decimalBase      = 10
	// Keep more than Docker's ring to tolerate concurrent event publication.
	dockerFingerprintLimit = 2 * dockerEventHistoryLimit
)

var ErrSpoolFull = errors.New("journal spool is full")

var (
	metaBucket               = []byte("meta")
	eventsBucket             = []byte("events")
	dockerFingerprintsBucket = []byte("docker_fingerprints")
	fingerprintOrderBucket   = []byte("docker_fingerprint_order")
	lastFingerprintKey       = []byte("last_docker_fingerprint")
	producerIDKey            = []byte("producer_id")
	nextSequenceKey          = []byte("next_sequence")
	acknowledgedSequenceKey  = []byte("acknowledged_sequence")
	pendingBytesKey          = []byte("pending_bytes")
	cursorTimeKey            = []byte("cursor_time_nanos")
	nodeSnapshotKey          = []byte("node_snapshot")
)

type Spool struct {
	db       *bolt.DB
	maxBytes uint64
	changed  chan struct{}
}

type SpoolStats struct {
	PendingEvents int
	PendingBytes  uint64
}

func OpenSpool(path string, maxBytes int64) (*Spool, error) {
	if path == "" {
		return nil, errors.New("journal spool path is empty")
	}
	if maxBytes <= 0 {
		return nil, errors.New("journal spool max bytes must be positive")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return nil, fmt.Errorf("create journal spool directory: %w", err)
	}
	db, err := bolt.Open(path, spoolFileMode, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, fmt.Errorf("open journal spool: %w", err)
	}
	s := &Spool{db: db, maxBytes: uint64(maxBytes), changed: make(chan struct{}, 1)}
	if err = db.Update(func(tx *bolt.Tx) error {
		meta, createErr := tx.CreateBucketIfNotExists(metaBucket)
		if createErr != nil {
			return createErr
		}
		if _, createErr = tx.CreateBucketIfNotExists(eventsBucket); createErr != nil {
			return createErr
		}
		if _, createErr = tx.CreateBucketIfNotExists(dockerFingerprintsBucket); createErr != nil {
			return createErr
		}
		if _, createErr = tx.CreateBucketIfNotExists(fingerprintOrderBucket); createErr != nil {
			return createErr
		}
		if meta.Get(producerIDKey) == nil {
			if putErr := meta.Put(producerIDKey, []byte(uuid.NewString())); putErr != nil {
				return putErr
			}
		}
		if meta.Get(nextSequenceKey) == nil {
			return putUint64(meta, nextSequenceKey, 1)
		}
		return nil
	}); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("initialize journal spool: %w", err)
	}
	return s, nil
}

func (s *Spool) Close() error {
	return s.db.Close()
}

func (s *Spool) ProducerID() (string, error) {
	var id string
	err := s.db.View(func(tx *bolt.Tx) error {
		id = string(tx.Bucket(metaBucket).Get(producerIDKey))
		return nil
	})
	return id, err
}

// AppendDocker stores a normalized Docker event and advances the durable Docker cursor.
// Replayed events are ignored by fingerprint, independently of timestamp order.
func (s *Spool) AppendDocker(event *pb.IncomingEvent, fingerprint []byte) (bool, error) {
	if event == nil || event.OccurredAt == nil {
		return false, errors.New("journal event and occurred_at are required")
	}
	if len(fingerprint) == 0 {
		return false, errors.New("docker event fingerprint is required")
	}
	inserted, err := s.append(event, event.OccurredAt.AsTime().UnixNano(), fingerprint, true)
	if inserted {
		s.signalChanged()
	}
	return inserted, err
}

func (s *Spool) AppendCollector(event *pb.IncomingEvent) error {
	inserted, err := s.append(event, 0, nil, false)
	if inserted {
		s.signalChanged()
	}
	return err
}

// AdvanceDockerCursor records an intentionally ignored or invalid Docker event
// so reconnects do not replay it forever.
func (s *Spool) AdvanceDockerCursor(at time.Time, fingerprint []byte) error {
	if at.IsZero() || len(fingerprint) == 0 {
		return errors.New("docker cursor timestamp and fingerprint are required")
	}
	return s.db.Update(func(tx *bolt.Tx) error {
		return advanceCursor(tx, at.UnixNano(), fingerprint)
	})
}

func (s *Spool) append(event *pb.IncomingEvent, cursorTime int64, fingerprint []byte, updateCursor bool) (bool, error) {
	inserted := false
	err := s.db.Update(func(tx *bolt.Tx) error {
		var appendErr error
		inserted, appendErr = s.appendTx(tx, event, cursorTime, fingerprint, updateCursor)
		return appendErr
	})
	return inserted, err
}

func (s *Spool) appendTx(
	tx *bolt.Tx,
	event *pb.IncomingEvent,
	cursorTime int64,
	fingerprint []byte,
	updateCursor bool,
) (bool, error) {
	meta := tx.Bucket(metaBucket)
	if updateCursor && tx.Bucket(dockerFingerprintsBucket).Get(fingerprint) != nil {
		return false, nil
	}

	sequence := getUint64(meta, nextSequenceKey)
	if sequence == 0 {
		sequence = 1
	}
	copyEvent := &pb.IncomingEvent{}
	proto.Merge(copyEvent, event)
	copyEvent.Sequence = sequence
	payload, err := proto.MarshalOptions{Deterministic: true}.Marshal(copyEvent)
	if err != nil {
		return false, fmt.Errorf("marshal journal event: %w", err)
	}
	pendingBytes := getUint64(meta, pendingBytesKey)
	if pendingBytes >= s.maxBytes || uint64(len(payload)) > s.maxBytes-pendingBytes {
		return false, ErrSpoolFull
	}
	if err = tx.Bucket(eventsBucket).Put(sequenceKey(sequence), payload); err != nil {
		return false, err
	}
	if err = putUint64(meta, nextSequenceKey, sequence+1); err != nil {
		return false, err
	}
	if err = putUint64(meta, pendingBytesKey, pendingBytes+uint64(len(payload))); err != nil {
		return false, err
	}
	if updateCursor {
		if err = advanceCursor(tx, cursorTime, fingerprint); err != nil {
			return false, err
		}
	}
	return true, nil
}

func (s *Spool) nodeSnapshot() ([]nodeState, error) {
	var snapshot []nodeState
	err := s.db.View(func(tx *bolt.Tx) error {
		payload := tx.Bucket(metaBucket).Get(nodeSnapshotKey)
		if payload == nil {
			return nil
		}
		return json.Unmarshal(payload, &snapshot)
	})
	return snapshot, err
}

// commitNodeSnapshot atomically records transitions and the snapshot that produced them.
// A retry therefore cannot append the same observed transition twice.
func (s *Spool) commitNodeSnapshot(snapshot []nodeState, nodeEvents []*pb.IncomingEvent) error {
	payload, err := json.Marshal(snapshot)
	if err != nil {
		return fmt.Errorf("marshal node snapshot: %w", err)
	}
	err = s.db.Update(func(tx *bolt.Tx) error {
		for _, event := range nodeEvents {
			if _, appendErr := s.appendTx(tx, event, 0, nil, false); appendErr != nil {
				return appendErr
			}
		}
		return tx.Bucket(metaBucket).Put(nodeSnapshotKey, payload)
	})
	if err == nil && len(nodeEvents) > 0 {
		s.signalChanged()
	}
	return err
}

func (s *Spool) CursorTime() (time.Time, error) {
	var nanos int64
	err := s.db.View(func(tx *bolt.Tx) error {
		nanos = getInt64(tx.Bucket(metaBucket), cursorTimeKey)
		return nil
	})
	if nanos == 0 {
		return time.Time{}, err
	}
	return time.Unix(0, nanos).UTC(), err
}

func (s *Spool) Pending(limit int) ([]*pb.IncomingEvent, error) {
	if limit <= 0 {
		return nil, errors.New("journal batch limit must be positive")
	}
	result := make([]*pb.IncomingEvent, 0, limit)
	err := s.db.View(func(tx *bolt.Tx) error {
		cursor := tx.Bucket(eventsBucket).Cursor()
		for key, value := cursor.First(); key != nil && len(result) < limit; key, value = cursor.Next() {
			event := &pb.IncomingEvent{}
			if err := proto.Unmarshal(value, event); err != nil {
				return fmt.Errorf("unmarshal journal event %d: %w", binary.BigEndian.Uint64(key), err)
			}
			result = append(result, event)
		}
		return nil
	})
	return result, err
}

func (s *Spool) Acknowledge(sequence uint64) error {
	err := s.db.Update(func(tx *bolt.Tx) error {
		meta := tx.Bucket(metaBucket)
		acknowledged := getUint64(meta, acknowledgedSequenceKey)
		if sequence <= acknowledged {
			return nil
		}
		events := tx.Bucket(eventsBucket)
		pendingBytes := getUint64(meta, pendingBytesKey)
		cursor := events.Cursor()
		for key, value := cursor.First(); key != nil && binary.BigEndian.Uint64(key) <= sequence; key, value = cursor.Next() {
			if uint64(len(value)) <= pendingBytes {
				pendingBytes -= uint64(len(value))
			}
			if err := cursor.Delete(); err != nil {
				return err
			}
		}
		if err := putUint64(meta, pendingBytesKey, pendingBytes); err != nil {
			return err
		}
		return putUint64(meta, acknowledgedSequenceKey, sequence)
	})
	if err == nil {
		s.signalChanged()
	}
	return err
}

// ReconcileServerAcknowledgement advances local state or starts a new producer
// history when the server has lost events already removed from the local spool.
func (s *Spool) ReconcileServerAcknowledgement(serverSequence uint64) (bool, error) {
	localAcknowledged, nextSequence, err := s.sequences()
	if err != nil {
		return false, err
	}
	if serverSequence < localAcknowledged {
		if err = s.rotateProducer(); err != nil {
			return false, err
		}
		return true, nil
	}
	if serverSequence >= nextSequence {
		return false, fmt.Errorf(
			"journal server acknowledged unknown sequence %d; local next sequence is %d",
			serverSequence,
			nextSequence,
		)
	}
	return false, s.Acknowledge(serverSequence)
}

func (s *Spool) Stats() (SpoolStats, error) {
	var stats SpoolStats
	err := s.db.View(func(tx *bolt.Tx) error {
		stats.PendingEvents = tx.Bucket(eventsBucket).Stats().KeyN
		stats.PendingBytes = getUint64(tx.Bucket(metaBucket), pendingBytesKey)
		return nil
	})
	return stats, err
}

func (s *Spool) sequences() (uint64, uint64, error) {
	var acknowledged, next uint64
	err := s.db.View(func(tx *bolt.Tx) error {
		meta := tx.Bucket(metaBucket)
		acknowledged = getUint64(meta, acknowledgedSequenceKey)
		next = getUint64(meta, nextSequenceKey)
		return nil
	})
	return acknowledged, next, err
}

//nolint:gocognit // Resequencing must be committed with the replacement producer identity.
func (s *Spool) rotateProducer() error {
	err := s.db.Update(func(tx *bolt.Tx) error {
		oldEvents := tx.Bucket(eventsBucket)
		payloads := make([][]byte, 0, oldEvents.Stats().KeyN)
		if err := oldEvents.ForEach(func(_, value []byte) error {
			payloads = append(payloads, append([]byte(nil), value...))
			return nil
		}); err != nil {
			return err
		}
		if err := tx.DeleteBucket(eventsBucket); err != nil {
			return err
		}
		newEvents, err := tx.CreateBucket(eventsBucket)
		if err != nil {
			return err
		}
		var pendingBytes uint64
		for i, payload := range payloads {
			event := &pb.IncomingEvent{}
			if err = proto.Unmarshal(payload, event); err != nil {
				return err
			}
			event.Sequence = uint64(i + 1)
			payload, err = proto.MarshalOptions{Deterministic: true}.Marshal(event)
			if err != nil {
				return err
			}
			if err = newEvents.Put(sequenceKey(event.Sequence), payload); err != nil {
				return err
			}
			pendingBytes += uint64(len(payload))
		}
		meta := tx.Bucket(metaBucket)
		if err = meta.Put(producerIDKey, []byte(uuid.NewString())); err != nil {
			return err
		}
		if err = putUint64(meta, acknowledgedSequenceKey, 0); err != nil {
			return err
		}
		if err = putUint64(meta, nextSequenceKey, uint64(len(payloads))+1); err != nil {
			return err
		}
		return putUint64(meta, pendingBytesKey, pendingBytes)
	})
	if err == nil {
		s.signalChanged()
	}
	return err
}

func (s *Spool) signalChanged() {
	select {
	case s.changed <- struct{}{}:
	default:
	}
}

func sequenceKey(sequence uint64) []byte {
	key := make([]byte, encodedUint64Len)
	binary.BigEndian.PutUint64(key, sequence)
	return key
}

func getUint64(bucket *bolt.Bucket, key []byte) uint64 {
	value := bucket.Get(key)
	if len(value) != encodedUint64Len {
		return 0
	}
	return binary.BigEndian.Uint64(value)
}

func putUint64(bucket *bolt.Bucket, key []byte, value uint64) error {
	encoded := make([]byte, encodedUint64Len)
	binary.BigEndian.PutUint64(encoded, value)
	return bucket.Put(key, encoded)
}

func (s *Spool) DockerFingerprint() ([]byte, error) {
	var fingerprint []byte
	err := s.db.View(func(tx *bolt.Tx) error {
		fingerprint = append([]byte(nil), tx.Bucket(metaBucket).Get(lastFingerprintKey)...)
		return nil
	})
	return fingerprint, err
}

func (s *Spool) HasDockerFingerprint(fingerprint []byte) (bool, error) {
	var known bool
	err := s.db.View(func(tx *bolt.Tx) error {
		known = tx.Bucket(dockerFingerprintsBucket).Get(fingerprint) != nil
		return nil
	})
	return known, err
}

func advanceCursor(tx *bolt.Tx, cursorTime int64, fingerprint []byte) error {
	fingerprints := tx.Bucket(dockerFingerprintsBucket)
	if fingerprints.Get(fingerprint) != nil {
		return nil
	}
	order := tx.Bucket(fingerprintOrderBucket)
	sequence, err := order.NextSequence()
	if err != nil {
		return err
	}
	key := sequenceKey(sequence)
	if err = fingerprints.Put(fingerprint, key); err != nil {
		return err
	}
	if err = order.Put(key, fingerprint); err != nil {
		return err
	}
	if sequence > dockerFingerprintLimit {
		oldest := sequenceKey(sequence - dockerFingerprintLimit)
		if err = fingerprints.Delete(order.Get(oldest)); err != nil {
			return err
		}
		if err = order.Delete(oldest); err != nil {
			return err
		}
	}
	meta := tx.Bucket(metaBucket)
	if cursorTime > getInt64(meta, cursorTimeKey) {
		if err = putInt64(meta, cursorTimeKey, cursorTime); err != nil {
			return err
		}
	}
	return meta.Put(lastFingerprintKey, fingerprint)
}

func getInt64(bucket *bolt.Bucket, key []byte) int64 {
	value := bucket.Get(key)
	if value == nil {
		return 0
	}
	parsed, err := strconv.ParseInt(string(value), decimalBase, 64)
	if err != nil {
		return 0
	}
	return parsed
}

func putInt64(bucket *bolt.Bucket, key []byte, value int64) error {
	return bucket.Put(key, strconv.AppendInt(nil, value, decimalBase))
}
