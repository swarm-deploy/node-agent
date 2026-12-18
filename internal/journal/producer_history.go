package journal

import (
	"encoding/json"

	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/v1"
	bolt "go.etcd.io/bbolt"
)

var (
	currentProducerKey = []byte("current_producer")
	priorProducersKey  = []byte("prior_producers")
)

// Each entry ends a contiguous run of pending events from a previous identity.
type producerRange struct {
	Last     uint64           `json:"last"`
	Metadata ProducerMetadata `json:"metadata"`
}

// BindProducer runs before collection starts. Keep one boundary per identity
// change, without adding metadata to each event or changing the spool UUID.
func (s *Spool) BindProducer(current ProducerMetadata) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		meta := tx.Bucket(metaBucket)
		var previous ProducerMetadata
		if data := meta.Get(currentProducerKey); data != nil {
			if err := json.Unmarshal(data, &previous); err != nil {
				return err
			}
		}
		if previous == current {
			return nil
		}
		if previous.NodeID != "" && (previous.NodeID != current.NodeID || previous.EngineID != current.EngineID) {
			if err := rememberProducer(meta, previous); err != nil {
				return err
			}
		}
		data, err := json.Marshal(current)
		if err != nil {
			return err
		}
		return meta.Put(currentProducerKey, data)
	})
}

func rememberProducer(meta *bolt.Bucket, previous ProducerMetadata) error {
	last := getUint64(meta, nextSequenceKey) - 1
	if last <= getUint64(meta, acknowledgedSequenceKey) {
		return nil
	}
	ranges, err := priorProducers(meta)
	if err != nil {
		return err
	}
	// A restart with no new events must not claim an older producer's backlog.
	if len(ranges) > 0 && ranges[len(ranges)-1].Last == last {
		return nil
	}
	return savePriorProducers(meta, append(ranges, producerRange{Last: last, Metadata: previous}))
}

func priorProducers(meta *bolt.Bucket) ([]producerRange, error) {
	data := meta.Get(priorProducersKey)
	if data == nil {
		return nil, nil
	}
	var ranges []producerRange
	err := json.Unmarshal(data, &ranges)
	return ranges, err
}

func savePriorProducers(meta *bolt.Bucket, ranges []producerRange) error {
	if len(ranges) == 0 {
		return meta.Delete(priorProducersKey)
	}
	data, err := json.Marshal(ranges)
	if err != nil {
		return err
	}
	return meta.Put(priorProducersKey, data)
}

// Advance the boundaries in the same transaction as the ACK or resequencing.
func advanceProducerRanges(meta *bolt.Bucket, ack uint64, rotate bool) error {
	ranges, err := priorProducers(meta)
	if err != nil || len(ranges) == 0 || (!rotate && ack < ranges[0].Last) {
		return err
	}
	for len(ranges) > 0 && ranges[0].Last <= ack {
		ranges = ranges[1:]
	}
	if rotate {
		for i := range ranges {
			ranges[i].Last -= ack
		}
	}
	return savePriorProducers(meta, ranges)
}

func (s *Spool) batchProducer(current ProducerMetadata, events []*pb.IncomingEvent) (*pb.ProducerMetadata, int, error) {
	limit := len(events)
	var id string
	err := s.db.View(func(tx *bolt.Tx) error {
		meta := tx.Bucket(metaBucket)
		id = string(meta.Get(producerIDKey))
		ranges, err := priorProducers(meta)
		if err != nil {
			return err
		}
		if len(ranges) > 0 {
			current = ranges[0].Metadata
			for i, event := range events {
				if event.Sequence > ranges[0].Last {
					limit = i
					break
				}
			}
		}
		return nil
	})
	return current.protobuf(id), limit, err
}
