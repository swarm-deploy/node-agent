package journal

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const (
	appendEventsFieldNumber = 2
	defaultMaxRequestBytes  = 2 << 20
	batchReductionFactor    = 2
)

type Sender struct {
	client            pb.JournalWriteServiceClient
	spool             *Spool
	metadata          ProducerMetadata
	batchSize         int
	heartbeatInterval time.Duration
	requestTimeout    time.Duration
	metrics           *Metrics
}

type ProducerMetadata struct {
	NodeID       string `json:"node_id"`
	NodeName     string `json:"node_name"`
	EngineID     string `json:"engine_id"`
	AgentVersion string `json:"agent_version"`
}

func NewSender(
	client pb.JournalWriteServiceClient,
	spool *Spool,
	metadata ProducerMetadata,
	batchSize int,
	heartbeatInterval time.Duration,
	requestTimeout time.Duration,
	metrics *Metrics,
) *Sender {
	return &Sender{
		client:            client,
		spool:             spool,
		metadata:          metadata,
		batchSize:         batchSize,
		heartbeatInterval: heartbeatInterval,
		requestTimeout:    requestTimeout,
		metrics:           metrics,
	}
}

//nolint:gocognit // The loop intentionally keeps batching, retries, wakeups, and heartbeats together.
func (s *Sender) Run(ctx context.Context) error {
	backoff := retryBackoff{}
	if err := s.heartbeat(ctx); err != nil {
		s.metrics.senderErrs.Inc()
		slog.Warn("initial node-journal heartbeat failed", slog.Any("err", err))
	}
	ticker := time.NewTicker(s.heartbeatInterval)
	defer ticker.Stop()

	for {
		events, err := s.spool.Pending(s.batchSize)
		if err != nil {
			return fmt.Errorf("read journal spool: %w", err)
		}
		if len(events) > 0 {
			err = s.send(ctx, events)
			if err == nil {
				backoff.Reset()
				continue
			}
			if isPermanentSendError(err) {
				return err
			}
			s.metrics.senderErrs.Inc()
			slog.Warn("failed to send events to node-journal", slog.Any("err", err))
			if err = backoff.Wait(ctx); err != nil {
				return nil
			}
			continue
		}

		select {
		case <-ctx.Done():
			return nil
		case <-s.spool.changed:
		case <-ticker.C:
			if err = s.heartbeat(ctx); err != nil {
				s.metrics.senderErrs.Inc()
				slog.Warn("node-journal heartbeat failed", slog.Any("err", err))
			} else {
				backoff.Reset()
			}
		}
	}
}

func (s *Sender) send(ctx context.Context, events []*pb.IncomingEvent) error {
	producer, limit, err := s.spool.batchProducer(s.metadata, events)
	if err != nil {
		return err
	}
	requestCtx, cancel := context.WithTimeout(ctx, s.requestTimeout)
	defer cancel()
	request := boundedAppendRequest(producer, events[:limit])
	response, err := s.client.AppendEvents(requestCtx, request)
	if err != nil {
		// A smaller server limit must not trap the same oversized batch at the
		// head of the spool. Keep normal backoff because this code also denotes
		// a full server queue; a single event remains durable and retryable.
		if status.Code(err) == codes.ResourceExhausted && len(request.Events) > 1 {
			s.batchSize = max(1, len(request.Events)/batchReductionFactor)
		}
		if status.Code(err) == codes.FailedPrecondition {
			if reconcileErr := s.reconcileSequenceFailure(err); reconcileErr != nil {
				return errors.Join(err, reconcileErr)
			}
			return nil
		}
		return err
	}
	rotated, err := s.spool.ReconcileServerAcknowledgement(response.GetAcknowledgedSequence())
	if err != nil {
		return fmt.Errorf("acknowledge journal events: %w", err)
	}
	if rotated {
		return errors.New("node-journal append acknowledgement moved backwards")
	}
	s.metrics.sent.Add(float64(response.GetIngested()))
	s.metrics.deduplicated.Add(float64(response.GetDeduplicated()))
	return nil
}

func boundedAppendRequest(producer *pb.ProducerMetadata, events []*pb.IncomingEvent) *pb.AppendEventsRequest {
	request := &pb.AppendEventsRequest{Producer: producer}
	size := proto.Size(request)
	for _, event := range events {
		eventSize := protowire.SizeTag(appendEventsFieldNumber) + protowire.SizeBytes(proto.Size(event))
		if len(request.Events) > 0 && size+eventSize > defaultMaxRequestBytes {
			break
		}
		request.Events = append(request.Events, event)
		size += eventSize
	}
	return request
}

func (s *Sender) heartbeat(ctx context.Context) error {
	producer, err := s.producer()
	if err != nil {
		return err
	}
	requestCtx, cancel := context.WithTimeout(ctx, s.requestTimeout)
	defer cancel()
	response, err := s.client.Heartbeat(requestCtx, &pb.HeartbeatRequest{Producer: producer})
	if err != nil {
		return err
	}
	rotated, err := s.spool.ReconcileServerAcknowledgement(response.GetAcknowledgedSequence())
	if err != nil {
		return fmt.Errorf("reconcile journal acknowledgement: %w", err)
	}
	if rotated {
		slog.Warn("node-journal acknowledgement moved backwards; started a new producer history")
	}
	return nil
}

func (s *Sender) producer() (*pb.ProducerMetadata, error) {
	id, err := s.spool.ProducerID()
	if err != nil {
		return nil, fmt.Errorf("read journal producer id: %w", err)
	}
	return s.metadata.protobuf(id), nil
}

func (m ProducerMetadata) protobuf(id string) *pb.ProducerMetadata {
	return &pb.ProducerMetadata{
		Id:           id,
		NodeId:       m.NodeID,
		NodeName:     m.NodeName,
		EngineId:     m.EngineID,
		AgentVersion: m.AgentVersion,
	}
}

func (s *Sender) reconcileSequenceFailure(err error) error {
	serverStatus, ok := status.FromError(err)
	if !ok {
		return errors.New("sequence failure has no gRPC status")
	}
	for _, detail := range serverStatus.Details() {
		failure, detailOK := detail.(*pb.SequenceFailure)
		if !detailOK {
			continue
		}
		rotated, reconcileErr := s.spool.ReconcileServerAcknowledgement(failure.GetAcknowledgedSequence())
		if rotated {
			slog.Warn("node-journal lost acknowledged events; started a new producer history")
		}
		return reconcileErr
	}
	return errors.New("sequence failure is missing SequenceFailure details")
}

func isPermanentSendError(err error) bool {
	//nolint:exhaustive // Only the explicitly non-retryable status codes are selected.
	switch status.Code(err) {
	case codes.InvalidArgument, codes.PermissionDenied, codes.Unauthenticated, codes.Unimplemented:
		return true
	default:
		return false
	}
}
