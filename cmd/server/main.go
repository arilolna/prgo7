// Media Processing Service — gRPC-сервер (рівні 1–3).
package main

import (
	"context"
	"crypto/subtle"
	"log"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	mediapb "media-service/proto"
)

const (
	listenAddr    = ":50051"
	defaultAPIKey = "secret-media-token"
	stageDelay    = 700 * time.Millisecond

	statusQueued     = "QUEUED"
	statusProcessing = "PROCESSING"
	statusCompleted  = "COMPLETED"
	statusCancelled  = "CANCELLED"
)

// apiKey можна перевизначити змінною середовища MEDIA_API_KEY.
var apiKey = getEnv("MEDIA_API_KEY", defaultAPIKey)

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// ---------------------------------------------------------------------
// Сховище завдань (в пам'яті, потокобезпечне)
// ---------------------------------------------------------------------

type job struct {
	id          string
	clientID    string
	filename    string
	format      mediapb.MediaFormat
	quality     int32
	status      string
	progress    int32
	createdAt   time.Time
	completedAt time.Time
}

type server struct {
	mediapb.UnimplementedMediaServiceServer

	mu   sync.RWMutex
	jobs map[string]*job
}

func newServer() *server {
	return &server{jobs: make(map[string]*job)}
}

// snapshot повертає копію завдання, щоб читати її поза м'ютексом.
func (s *server) snapshot(id string) (job, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	j, ok := s.jobs[id]
	if !ok {
		return job{}, false
	}
	return *j, true
}

func (s *server) update(id string, fn func(*job)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if j, ok := s.jobs[id]; ok {
		fn(j)
	}
}

// ---------------------------------------------------------------------
// Unary RPC
// ---------------------------------------------------------------------

func (s *server) SubmitJob(_ context.Context, req *mediapb.ProcessMediaRequest) (*mediapb.JobResponse, error) {
	switch {
	case req.GetClientId() == "":
		return nil, status.Error(codes.InvalidArgument, "client_id is required")
	case req.GetFilename() == "":
		return nil, status.Error(codes.InvalidArgument, "filename is required")
	case req.GetTargetFormat() == mediapb.MediaFormat_MEDIA_FORMAT_UNSPECIFIED:
		return nil, status.Error(codes.InvalidArgument, "target_format must be specified")
	case req.GetQualityLevel() < 1 || req.GetQualityLevel() > 100:
		return nil, status.Errorf(codes.InvalidArgument,
			"quality_level must be in range 1..100, got %d", req.GetQualityLevel())
	}

	j := &job{
		id:        uuid.NewString(),
		clientID:  req.GetClientId(),
		filename:  req.GetFilename(),
		format:    req.GetTargetFormat(),
		quality:   req.GetQualityLevel(),
		status:    statusQueued,
		createdAt: time.Now(),
	}

	s.mu.Lock()
	s.jobs[j.id] = j
	s.mu.Unlock()

	log.Printf("[STORAGE] Job registered: ID=%s Filename=%s TargetFormat=%s Status=%s",
		j.id, j.filename, j.format, j.status)

	return &mediapb.JobResponse{
		JobId:     j.id,
		Status:    j.status,
		CreatedAt: j.createdAt.Unix(),
	}, nil
}

func (s *server) GetJobStatus(_ context.Context, req *mediapb.GetJobStatusRequest) (*mediapb.JobStatusResponse, error) {
	j, ok := s.snapshot(req.GetJobId())
	if !ok {
		return nil, status.Errorf(codes.NotFound, "job %q not found", req.GetJobId())
	}
	resp := &mediapb.JobStatusResponse{
		JobId:           j.id,
		Status:          j.status,
		ProgressPercent: j.progress,
	}
	if !j.completedAt.IsZero() {
		resp.CompletedAt = j.completedAt.Unix()
	}
	return resp, nil
}

// ---------------------------------------------------------------------
// Server Streaming RPC
// ---------------------------------------------------------------------

type stage struct {
	name    string
	percent int32
}

var stages = []stage{
	{"Demuxing input stream", 25},
	{"Encoding video frames", 50},
	{"Remuxing audio and headers", 75},
	{"Process completed successfully", 100},
}

func (s *server) TrackProgress(req *mediapb.GetJobStatusRequest, stream mediapb.MediaService_TrackProgressServer) error {
	id := req.GetJobId()

	j, ok := s.snapshot(id)
	if !ok {
		return status.Errorf(codes.NotFound, "job %q not found", id)
	}

	// Завдання вже завершене — просто повідомляємо фінальний стан.
	if j.status == statusCompleted {
		return stream.Send(&mediapb.ProgressUpdate{
			JobId:           id,
			CurrentStage:    "Process completed successfully",
			ProgressPercent: 100,
			IsCompleted:     true,
		})
	}

	log.Printf("[STREAM] Client connected to track progress for JobID=%s", id)
	s.update(id, func(j *job) { j.status = statusProcessing })

	ctx := stream.Context()
	for _, st := range stages {
		timer := time.NewTimer(stageDelay)
		select {
		case <-ctx.Done():
			// Клієнт відключився або вичерпав дедлайн — зупиняємо обробку
			// негайно, щоб не витікали горутини та ресурси.
			timer.Stop()
			s.update(id, func(j *job) {
				if j.status != statusCompleted {
					j.status = statusCancelled
				}
			})
			log.Printf("[STREAM] Tracking cancelled by client for JobID=%s", id)
			return status.Error(codes.Canceled, "Client canceled tracking")
		case <-timer.C:
		}

		s.update(id, func(j *job) { j.progress = st.percent })

		update := &mediapb.ProgressUpdate{
			JobId:           id,
			CurrentStage:    st.name,
			ProgressPercent: st.percent,
			IsCompleted:     st.percent == 100,
		}
		if err := stream.Send(update); err != nil {
			return err
		}
		log.Printf("[STREAM] JobID=%s -> Sent stage %q (%d%%)", id, st.name, st.percent)
	}

	s.update(id, func(j *job) {
		j.status = statusCompleted
		j.progress = 100
		j.completedAt = time.Now()
	})
	log.Printf("[STREAM] Progress tracking finished for JobID=%s", id)
	return nil
}

// ---------------------------------------------------------------------
// Interceptors: автентифікація + логування/хронометраж
// ---------------------------------------------------------------------

func authenticate(ctx context.Context) error {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "Invalid or missing API key")
	}
	keys := md.Get("x-api-key")
	if len(keys) == 0 || subtle.ConstantTimeCompare([]byte(keys[0]), []byte(apiKey)) != 1 {
		return status.Error(codes.Unauthenticated, "Invalid or missing API key")
	}
	return nil
}

func clientAddr(ctx context.Context) string {
	if p, ok := peer.FromContext(ctx); ok && p.Addr != nil {
		return p.Addr.String()
	}
	return "unknown"
}

func unaryInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	start := time.Now()
	authResult := "SUCCESS"

	var resp any
	err := authenticate(ctx)
	if err != nil {
		authResult = "REJECTED"
	} else {
		resp, err = handler(ctx, req)
	}

	log.Printf("[INTERCEPTOR] Unary call Method=%s Client=%s Auth=%s Status=%s Duration=%s",
		info.FullMethod, clientAddr(ctx), authResult, status.Code(err), time.Since(start))
	return resp, err
}

// streamInterceptor захищає потокові методи: без нього TrackProgress
// залишився б відкритим повз автентифікацію.
func streamInterceptor(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	start := time.Now()
	ctx := ss.Context()
	authResult := "SUCCESS"

	err := authenticate(ctx)
	if err != nil {
		authResult = "REJECTED"
	} else {
		err = handler(srv, ss)
	}

	log.Printf("[INTERCEPTOR] Stream call Method=%s Client=%s Auth=%s Status=%s Duration=%s",
		info.FullMethod, clientAddr(ctx), authResult, status.Code(err), time.Since(start))
	return err
}

// ---------------------------------------------------------------------

func main() {
	lis, err := net.Listen("tcp", listenAddr)
	if err != nil {
		log.Fatalf("[SERVER] failed to listen on %s: %v", listenAddr, err)
	}

	srv := grpc.NewServer(
		grpc.UnaryInterceptor(unaryInterceptor),
		grpc.StreamInterceptor(streamInterceptor),
	)
	mediapb.RegisterMediaServiceServer(srv, newServer())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		log.Println("[SERVER] Shutting down gracefully...")
		srv.GracefulStop()
	}()

	log.Printf("[SERVER] Starting Media Processing gRPC service on %s...", listenAddr)
	if err := srv.Serve(lis); err != nil {
		log.Fatalf("[SERVER] serve error: %v", err)
	}
}
