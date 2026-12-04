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
	NodeID       string
	NodeName     string
	EngineID     string
	AgentVersion string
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
	producer, err := s.producer()
	if err != nil {
		return err
	}
	requestCtx, cancel := context.WithTimeout(ctx, s.requestTimeout)
	defer cancel()
	response, err := s.client.AppendEvents(requestCtx, &pb.AppendEventsRequest{
		Producer: producer,
		Events:   events,
	})
	if err != nil {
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
	return &pb.ProducerMetadata{
		Id:           id,
		NodeId:       s.metadata.NodeID,
		NodeName:     s.metadata.NodeName,
		EngineId:     s.metadata.EngineID,
		AgentVersion: s.metadata.AgentVersion,
	}, nil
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
