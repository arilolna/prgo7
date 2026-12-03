// Media Processing Service — консольний gRPC-клієнт (рівні 2–3).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	mediapb "media-service/proto"
)

const timeFmt = "2006-01-02 15:04:05"

func withAPIKey(ctx context.Context, key string) context.Context {
	return metadata.NewOutgoingContext(ctx, metadata.Pairs("x-api-key", key))
}

func main() {
	addr := flag.String("addr", "localhost:50051", "адреса gRPC-сервера")
	key := flag.String("key", "secret-media-token", "значення x-api-key")
	flag.Parse()

	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("cannot create client: %v", err)
	}
	defer conn.Close()
	client := mediapb.NewMediaServiceClient(conn)

	req := &mediapb.ProcessMediaRequest{
		ClientId:     "client-service-01",
		Filename:     "input_video.mov",
		TargetFormat: mediapb.MediaFormat_MEDIA_FORMAT_MP4,
		QualityLevel: 80,
	}

	fmt.Println("=== Media Processing Service CLI Client ===")

	// ---- Крок 1: негативні сценарії автентифікації ----
	fmt.Println("\n[Step 1] Attempting RPC call WITHOUT authentication metadata...")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_, err = client.SubmitJob(ctx, req)
	cancel()
	expectUnauthenticated(err)

	fmt.Println("\n[Step 1b] Attempting RPC call with WRONG API key...")
	ctx, cancel = context.WithTimeout(withAPIKey(context.Background(), "wrong-key"), 5*time.Second)
	_, err = client.SubmitJob(ctx, req)
	cancel()
	expectUnauthenticated(err)

	// ---- Крок 2: SubmitJob з коректним ключем ----
	fmt.Printf("\n[Step 2] Sending SubmitJob request with valid metadata (x-api-key: %s)...\n", *key)
	authCtx := withAPIKey(context.Background(), *key)

	ctx, cancel = context.WithTimeout(authCtx, 5*time.Second)
	job, err := client.SubmitJob(ctx, req)
	cancel()
	if err != nil {
		fatalRPC("SubmitJob", err)
	}
	fmt.Println("[SUCCESS] Job created successfully:")
	fmt.Printf("  - Job ID:        %s\n", job.GetJobId())
	fmt.Printf("  - Initial State: %s\n", job.GetStatus())
	fmt.Printf("  - Submitted At:  %s\n", time.Unix(job.GetCreatedAt(), 0).Format(timeFmt))

	// ---- Крок 3: Server Streaming ----
	fmt.Println("\n[Step 3] Subscribing to Server Streaming: TrackProgress...")
	streamCtx, streamCancel := context.WithTimeout(authCtx, 30*time.Second)
	defer streamCancel()

	stream, err := client.TrackProgress(streamCtx, &mediapb.GetJobStatusRequest{JobId: job.GetJobId()})
	if err != nil {
		fatalRPC("TrackProgress", err)
	}
	for {
		upd, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break // сервер штатно завершив потік
		}
		if err != nil {
			fatalRPC("TrackProgress stream", err)
		}
		suffix := "..."
		if upd.GetIsCompleted() {
			suffix = "!"
		}
		fmt.Printf("  [%d%%] %s%s\n", upd.GetProgressPercent(), upd.GetCurrentStage(), suffix)
	}

	// ---- Крок 4: фінальний статус ----
	fmt.Println("\n[Step 4] Checking final job status via GetJobStatus RPC...")
	ctx, cancel = context.WithTimeout(authCtx, 5*time.Second)
	st, err := client.GetJobStatus(ctx, &mediapb.GetJobStatusRequest{JobId: job.GetJobId()})
	cancel()
	if err != nil {
		fatalRPC("GetJobStatus", err)
	}
	fmt.Printf("  - Current Status: %s\n", st.GetStatus())
	fmt.Printf("  - Progress:       %d%%\n", st.GetProgressPercent())
	if st.GetCompletedAt() != 0 {
		fmt.Printf("  - Completed At:   %s\n", time.Unix(st.GetCompletedAt(), 0).Format(timeFmt))
	}

	// ---- Крок 5: NotFound ----
	fmt.Println("\n[Step 5] Requesting a non-existent job (expecting NotFound)...")
	ctx, cancel = context.WithTimeout(authCtx, 5*time.Second)
	_, err = client.GetJobStatus(ctx, &mediapb.GetJobStatusRequest{JobId: "does-not-exist"})
	cancel()
	if status.Code(err) == codes.NotFound {
		fmt.Printf("[INFO] Got expected NotFound: %s\n", status.Convert(err).Message())
	} else {
		fmt.Printf("[WARN] Unexpected result: %v\n", err)
	}

	fmt.Println("\n=== Processing pipeline finished successfully ===")
}

func expectUnauthenticated(err error) {
	st, ok := status.FromError(err)
	if err != nil && ok && st.Code() == codes.Unauthenticated {
		fmt.Printf("[ERROR] Server responded with gRPC error: %v\n", err)
		fmt.Println("[INFO] Authentication enforcement verified successfully.")
		return
	}
	fmt.Printf("[FAIL] Expected Unauthenticated, got: %v\n", err)
	os.Exit(1)
}

func fatalRPC(op string, err error) {
	st, _ := status.FromError(err)
	switch st.Code() {
	case codes.Unauthenticated:
		fmt.Printf("[ERROR] %s: access denied (%s)\n", op, st.Message())
	case codes.NotFound:
		fmt.Printf("[ERROR] %s: not found (%s)\n", op, st.Message())
	default:
		fmt.Printf("[ERROR] %s failed: code=%s msg=%s\n", op, st.Code(), st.Message())
	}
	os.Exit(1)
}
