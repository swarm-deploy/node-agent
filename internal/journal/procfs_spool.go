package journal

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/v1"
	bolt "go.etcd.io/bbolt"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var procfsSnapshotKey = []byte("procfs_snapshot")

var errProcfsUnchanged = errors.New("procfs snapshot is unchanged")

func (s *Spool) recordProcfs(observed procfsSnapshot, engineID string, detectedAt time.Time) (bool, error) {
	if observed.BootID == "" || observed.NodeID == "" {
		return false, nil
	}
	inserted := false
	err := s.db.Update(func(tx *bolt.Tx) error {
		meta := tx.Bucket(metaBucket)
		var before procfsSnapshot
		if data := meta.Get(procfsSnapshotKey); data != nil {
			if err := json.Unmarshal(data, &before); err != nil {
				return fmt.Errorf("decode journal procfs snapshot: %w", err)
			}
		}
		after, event := procfsTransition(before, observed, engineID, detectedAt)
		if before == after {
			return errProcfsUnchanged
		}
		if event != nil {
			if err := s.appendEvent(tx, event); err != nil {
				return err
			}
		}
		data, err := json.Marshal(after)
		if err != nil {
			return err
		}
		inserted = event != nil
		return meta.Put(procfsSnapshotKey, data)
	})
	if errors.Is(err, errProcfsUnchanged) {
		return false, nil
	}
	if err == nil && inserted {
		s.signalChanged()
	}
	return err == nil && inserted, err
}

func procfsTransition(
	before, after procfsSnapshot,
	engineID string,
	detectedAt time.Time,
) (procfsSnapshot, *pb.IncomingEvent) {
	switch {
	case before.NodeID != after.NodeID || before.BootID == "":
		return after, nil
	case before.BootID != after.BootID:
		return after, procfsEvent("node", "rebooted", after.NodeID, after, detectedAt)
	case after.Daemon.PID == 0:
		return before, nil
	case before.Daemon.PID != 0 && before.Daemon != after.Daemon:
		return after, procfsEvent("daemon", "restarted", engineID, after, detectedAt)
	default:
		return after, nil
	}
}

func procfsEvent(objectType, action, actorID string, snapshot procfsSnapshot, at time.Time) *pb.IncomingEvent {
	const source = "procfs"
	hash := sha256.New()
	for _, field := range []string{source, objectType, action, snapshot.NodeID, snapshot.BootID} {
		writeHashString(hash, field)
	}
	if objectType == "daemon" {
		writeHashString(hash, actorID)
		writeHashString(hash, strconv.FormatUint(snapshot.Daemon.PID, decimalBase))
		writeHashString(hash, strconv.FormatUint(snapshot.Daemon.StartTime, decimalBase))
	}
	id := hex.EncodeToString(hash.Sum(nil))
	return &pb.IncomingEvent{
		OccurredAt: timestamppb.New(at.UTC()), Source: source, Scope: localScope, ObjectType: objectType,
		Action: action, ActorId: actorID, SourceEventId: &id,
	}
}
