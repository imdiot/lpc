# LPC - Local Procedure Call

An in-process RPC (Local Procedure Call) framework for Go, inspired by `net/rpc`, `gRPC`, and `rpcx`. Provides service invocation mechanisms within a single process.

## Features

- Channel-based communication with reflection caching
- Type-safe method calls using Go's type system
- Multiple scheduler options (sequential, Go goroutine, Ants goroutine pool)
- `context.Context` support for timeout and cancellation
- Error handling with custom error types
- Graceful shutdown support
- Optional dependency on `github.com/panjf2000/ants/v2` for goroutine pool support

## Installation

```bash
go get github.com/imdiot/lpc
```

## Quick Start

### Basic Example

```go
package main

import (
    "context"
    "fmt"
    "log"

    "github.com/imdiot/lpc"
)

// Define service
type MathService struct{}

// Service method must follow this signature:
// func(ctx context.Context, args Type, reply *Type) error
func (m *MathService) Add(ctx context.Context, args struct{ A, B int }, reply *int) error {
    *reply = args.A + args.B
    return nil
}

func main() {
    // Create server
    server := lpc.NewServer(context.Background(), &MathService{})
    defer server.Shutdown(context.Background())

    // Create client
    client := lpc.NewClient(server)

    // Synchronous call
    var result int
    err := client.Call(context.Background(), "Add", struct{ A, B int }{A: 10, B: 20}, &result)
    if err != nil {
        log.Fatal(err)
    }
    fmt.Printf("Result: %d\n", result) // Output: Result: 30
}
```

### Asynchronous Call

```go
// Asynchronous call
call := client.Go(context.Background(), "Add", struct{ A, B int }{A: 5, B: 7}, &result)

// Do other work...

// Wait for result
select {
case <-call.Done:
    if call.Error != nil {
        log.Fatal(call.Error)
    }
    fmt.Printf("Result: %d\n", result)
case <-time.After(5 * time.Second):
    log.Fatal("Call timeout")
}
```

### With Timeout

```go
ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
defer cancel()

var result int
err := client.Call(ctx, "Add", struct{ A, B int }{A: 1, B: 2}, &result)
if err != nil {
    if err == context.DeadlineExceeded {
        fmt.Println("Call timeout")
    } else {
        log.Fatal(err)
    }
}
```

## Method Signature Requirements

Service methods must follow this exact signature:

```go
func(ctx context.Context, args Type, reply *Type) error
```

**Requirements:**
- First parameter: `context.Context` (required)
- Second parameter: `args` (request parameter, any type)
- Third parameter: `reply` (response parameter, must be a pointer)
- Return value: `error`
- Method name: Must start with uppercase (exported method)

**Example:**

```go
type MyService struct{}

// Valid method
func (s *MyService) Process(ctx context.Context, args MyArgs, reply *MyReply) error {
    // Implementation
    return nil
}

// Invalid methods (will be filtered out)
func (s *MyService) Invalid1(ctx context.Context, args MyArgs) error { } // Missing reply
func (s *MyService) Invalid2(args MyArgs, reply *MyReply) error { }      // Missing context
func (s *MyService) Invalid3(ctx context.Context, args MyArgs, reply *MyReply) { } // Missing error return
```

## Configuration

### Channel Size

Control the buffer size of the call channel:

```go
server := lpc.NewServer(ctx, service, lpc.WithChannelSize(256))
```

Default: `128`

### Schedulers

LPC supports three scheduler types for different concurrency requirements:

#### 1. Sequential Scheduler (Non-concurrent)

All tasks execute sequentially in the current goroutine:

```go
scheduler := lpc.NewSequentialScheduler()
server := lpc.NewServer(ctx, service, lpc.WithScheduler(scheduler))
```

Suitable for sequential execution or when avoiding goroutine overhead.

#### 2. Go Scheduler (Default)

Each task executes in a separate goroutine:

```go
scheduler := lpc.NewGoScheduler()
server := lpc.NewServer(ctx, service, lpc.WithScheduler(scheduler))
```

Suitable for general concurrent execution.

#### 3. Ants Scheduler (Goroutine Pool)

Tasks execute using a goroutine pool with limited concurrency:

```go
scheduler, err := lpc.NewAntsScheduler(100) // Pool size: 100
if err != nil {
    log.Fatal(err)
}
server := lpc.NewServer(ctx, service, lpc.WithScheduler(scheduler))
defer scheduler.Release() // Release pool resources after shutdown
```

Suitable for scenarios where you want to limit goroutine creation.

**Note**: For `AntsScheduler`, you must call `Release()` after `Server.Shutdown()` to free pool resources.

## API Reference

### Server

#### `NewServer(ctx context.Context, rcvr any, opts ...Option) *Server`

Creates a new Server instance.

- `ctx`: Controls the Server's lifecycle. When cancelled, graceful shutdown is triggered.
- `rcvr`: Service instance (must be non-nil). Server scans and caches all LPC-compliant methods.
- `opts`: Optional configurations (channel size, scheduler).

#### `Shutdown(ctx context.Context) error`

Gracefully shuts down the Server.

- Closes the channel to stop accepting new calls.
- Waits for all in-flight calls to complete.
- Returns an error if timeout occurs.

**Note**: For `AntsScheduler`, call `Release()` after `Shutdown()`.

### Client

#### `NewClient(server *Server) *Client`

Creates a new Client instance.

- `server`: Must be non-nil. Client holds a reference to Server's call channel.

#### `Call(ctx context.Context, method string, args any, reply any) error`

Synchronously calls a service method.

- Blocks until method call completes or Context is cancelled.
- Returns an error if the call fails.

#### `Go(ctx context.Context, method string, args any, reply any) *Call`

Asynchronously calls a service method.

- Returns `Call` immediately.
- Caller can wait for result via `call.Done`.
- Check `call.Error` for errors.

### Call

```go
type Call struct {
    Method string          // Method name
    Ctx    context.Context // Context for timeout and cancellation
    Args   any             // Request parameter
    Reply  any             // Response result (must be a pointer)
    Error  error           // Error information
    Done   chan *Call      // Completion notification channel
}
```

## Error Types

```go
ErrCallFailed             // Call failed (e.g., panic occurred)
ErrInvalidArgs            // Invalid args parameter
ErrInvalidMethodName      // Invalid method name (empty)
ErrInvalidMethodSignature // Invalid method signature
ErrInvalidReply           // Invalid reply (must be a pointer)
ErrMethodNotFound         // Method not found
ErrServerClosed           // Server is closed
```

## Examples

See the [example](example/main.go) directory for complete examples including:

- Synchronous calls
- Asynchronous calls
- Timeout control
- Graceful shutdown
- Different schedulers

## Performance

Some implementation details:

- Method information is cached at initialization
- Channel-based inter-goroutine communication
- Direct pointer passing for reply values
- Configurable concurrency via schedulers

Run benchmarks:

```bash
go test -bench=. -benchmem
```

## Architecture

```
┌─────────────┐
│   Client    │
│  (Caller)   │
└──────┬──────┘
       │
       │ Send Call to channel
       │ callChan <- call
       ▼
┌─────────────────┐
│  Channel (chan) │  ← Message passing channel
└────────┬────────┘
         │
         │ Server receives from channel
         ▼
┌─────────────────┐
│     Server       │  ← Holds single service
│  - NewServer()   │     Starts goroutine for processing
│  - serve()       │
└────────┬────────┘
         │
         │ Reflection call
         ▼
┌─────────────────┐
│  Service Method  │
│  (Actual method) │
└─────────────────┘
         │
         │ Write result to Call
         │ call.Done <- call
         ▼
┌─────────────────┐
│   Client waits   │  ← Receive result from Done channel
└─────────────────┘
```

## Requirements

- Go 1.25 or later

## License

This project is licensed under the MIT License.

## Contributing

Contributions are welcome.

