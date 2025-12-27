package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/imdiot/lpc"
)

// AddArgs represents addition parameters
type AddArgs struct {
	A, B int
}

// MathService is a math service
type MathService struct{}

// Add is an addition method
func (m *MathService) Add(ctx context.Context, args AddArgs, reply *int) error {
	*reply = args.A + args.B
	return nil
}

// Subtract is a subtraction method
func (m *MathService) Subtract(ctx context.Context, args AddArgs, reply *int) error {
	*reply = args.A - args.B
	return nil
}

func main() {
	// Create Server, pass in service (automatically starts goroutine for processing)
	// Use default configuration (channel size = 128, scheduler = GoScheduler)
	server := lpc.NewServer(context.Background(), &MathService{})

	// Or use custom configuration
	// server := lpc.NewServer(context.Background(), &MathService{}, lpc.WithChannelSize(256))

	// Use sequential scheduler (non-concurrent execution)
	// server := lpc.NewServer(context.Background(), &MathService{}, lpc.WithScheduler(lpc.NewSequentialScheduler()))

	// Use Go concurrent scheduler (default)
	// server := lpc.NewServer(context.Background(), &MathService{}, lpc.WithScheduler(lpc.NewGoScheduler()))

	// Use ants goroutine pool scheduler
	// antsScheduler, err := lpc.NewAntsScheduler(10) // Pool size is 10
	// if err != nil {
	// 	log.Fatal(err)
	// }
	// server := lpc.NewServer(context.Background(), &MathService{}, lpc.WithScheduler(antsScheduler))

	// Create Client
	client := lpc.NewClient(server)

	// Example 1: Synchronous call (with Context)
	fmt.Println("=== Synchronous Call Example ===")
	var result1 int
	err := client.Call(context.Background(), "Add", AddArgs{A: 10, B: 20}, &result1)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Add(10, 20) = %d\n", result1)

	// Example 2: Synchronous call
	fmt.Println("\n=== Synchronous Call Example ===")
	var result2 int
	err = client.Call(context.Background(), "Subtract", AddArgs{A: 30, B: 15}, &result2)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Subtract(30, 15) = %d\n", result2)

	// Example 3: Asynchronous call
	fmt.Println("\n=== Asynchronous Call Example ===")
	var result3 int
	call := client.Go(context.Background(), "Add", AddArgs{A: 5, B: 7}, &result3)

	// Can continue doing other things
	fmt.Println("Doing other operations...")
	time.Sleep(100 * time.Millisecond)

	// Wait for result
	select {
	case <-call.Done:
		if call.Error != nil {
			log.Fatal(call.Error)
		}
		fmt.Printf("Add(5, 7) = %d\n", result3)
	case <-time.After(5 * time.Second):
		log.Fatal("Call timeout")
	}

	// Example 4: Timeout control
	fmt.Println("\n=== Timeout Control Example ===")
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	var result4 int
	err = client.Call(ctx, "Add", AddArgs{A: 1, B: 2}, &result4)
	if err != nil {
		if err == context.DeadlineExceeded {
			fmt.Println("Call timeout")
		} else {
			log.Fatal(err)
		}
	} else {
		fmt.Printf("Add(1, 2) = %d\n", result4)
	}

	// Example 5: Graceful shutdown
	fmt.Println("\n=== Graceful Shutdown Example ===")
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("Server shutdown error: %v", err)
	} else {
		fmt.Println("Server gracefully shut down")
	}
}
