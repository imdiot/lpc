package lpc

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// TestService is a test service
type TestService struct{}

// Add is a method with Context
func (s *TestService) Add(ctx context.Context, args struct{ A, B int }, reply *int) error {
	*reply = args.A + args.B
	return nil
}

// Subtract is a method with Context
func (s *TestService) Subtract(ctx context.Context, args struct{ A, B int }, reply *int) error {
	*reply = args.A - args.B
	return nil
}

// ErrorMethod is a method that returns an error
func (s *TestService) ErrorMethod(ctx context.Context, args struct{}, reply *int) error {
	return errors.New("test error")
}

// SlowMethod is a slow method (for testing timeout)
func (s *TestService) SlowMethod(ctx context.Context, args struct{}, reply *int) error {
	time.Sleep(2 * time.Second)
	*reply = 42
	return nil
}

// PanicMethod is a method that panics (for testing panic handling)
func (s *TestService) PanicMethod(ctx context.Context, args struct{}, reply *int) error {
	panic("test panic")
}

// InvalidMethod1 is an invalid method: too many parameters
func (s *TestService) InvalidMethod1(ctx context.Context, args struct{}, reply *int, extra int) error {
	return nil
}

// InvalidMethod2 is an invalid method: return value is not error
func (s *TestService) InvalidMethod2(ctx context.Context, args struct{}, reply *int) int {
	return 0
}

// InvalidMethod3 is an invalid method: no return value
func (s *TestService) InvalidMethod3(ctx context.Context, args struct{}, reply *int) {
}

// InvalidMethod4 is an invalid method: only receiver
func (s *TestService) InvalidMethod4() error {
	return nil
}

// InvalidMethod5 is an invalid method: only receiver and context
func (s *TestService) InvalidMethod5(ctx context.Context) error {
	return nil
}

// SumSlice is a method that processes slice parameters
func (s *TestService) SumSlice(ctx context.Context, args []int, reply *int) error {
	sum := 0
	for _, v := range args {
		sum += v
	}
	*reply = sum
	return nil
}

// ProcessMap is a method that processes map parameters
func (s *TestService) ProcessMap(ctx context.Context, args map[string]int, reply *int) error {
	sum := 0
	for _, v := range args {
		sum += v
	}
	*reply = sum
	return nil
}

// ReturnSlice is a method that returns a slice
func (s *TestService) ReturnSlice(ctx context.Context, args struct{ Count int }, reply *[]int) error {
	result := make([]int, args.Count)
	for i := 0; i < args.Count; i++ {
		result[i] = i + 1
	}
	*reply = result
	return nil
}

// ReturnMap is a method that returns a map
func (s *TestService) ReturnMap(ctx context.Context, args struct{ Keys []string }, reply *map[string]int) error {
	result := make(map[string]int)
	for i, key := range args.Keys {
		result[key] = i + 1
	}
	*reply = result
	return nil
}

// HandleNilArgs is a method that handles nil args
func (s *TestService) HandleNilArgs(ctx context.Context, args *struct{}, reply *int) error {
	*reply = 42
	return nil
}

// ============================================================================
// Server Tests
// ============================================================================

func TestNewServer(t *testing.T) {
	service := &TestService{}
	server := NewServer(context.Background(), service)
	if server == nil {
		t.Fatal("NewServer returned nil")
	}
	if server.svc == nil {
		t.Error("Server svc not set correctly")
	}
	if server.svc.rcvr.Interface() != service {
		t.Error("Server service not set correctly")
	}
}

func TestNewServer_NilService(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Error("Expected panic for nil service")
		}
	}()
	NewServer(context.Background(), nil)
}

func TestNewServer_WithChannelSize(t *testing.T) {
	service := &TestService{}

	// Test default channel size
	server1 := NewServer(context.Background(), service)
	if cap(server1.callChan) != DefaultChannelSize {
		t.Errorf("Expected default channel size %d, got %d", DefaultChannelSize, cap(server1.callChan))
	}
	server1.Shutdown(context.Background())

	// Test custom channel size
	customSize := 256
	server2 := NewServer(context.Background(), service, WithChannelSize(customSize))
	if cap(server2.callChan) != customSize {
		t.Errorf("Expected channel size %d, got %d", customSize, cap(server2.callChan))
	}
	server2.Shutdown(context.Background())

	// Test multiple options
	server3 := NewServer(context.Background(), service, WithChannelSize(512))
	if cap(server3.callChan) != 512 {
		t.Errorf("Expected channel size 512, got %d", cap(server3.callChan))
	}
	server3.Shutdown(context.Background())
}

func TestNewServer_WithScheduler(t *testing.T) {
	service := &TestService{}

	// Test sequential scheduler
	server1 := NewServer(context.Background(), service, WithScheduler(NewSequentialScheduler()))
	if server1.scheduler == nil {
		t.Error("Scheduler not set")
	}
	var result1 int
	err := NewClient(server1).Call(context.Background(), "Add", struct{ A, B int }{A: 1, B: 2}, &result1)
	if err != nil {
		t.Fatalf("Call failed: %v", err)
	}
	if result1 != 3 {
		t.Errorf("Expected 3, got %d", result1)
	}
	server1.Shutdown(context.Background())

	// Test Go concurrent scheduler
	server2 := NewServer(context.Background(), service, WithScheduler(NewGoScheduler()))
	if server2.scheduler == nil {
		t.Error("Scheduler not set")
	}
	var result2 int
	err = NewClient(server2).Call(context.Background(), "Add", struct{ A, B int }{A: 3, B: 4}, &result2)
	if err != nil {
		t.Fatalf("Call failed: %v", err)
	}
	if result2 != 7 {
		t.Errorf("Expected 7, got %d", result2)
	}
	server2.Shutdown(context.Background())

	// Test ants goroutine pool scheduler
	antsScheduler, err := NewAntsScheduler(10)
	if err != nil {
		t.Fatalf("Failed to create ants scheduler: %v", err)
	}
	server3 := NewServer(context.Background(), service, WithScheduler(antsScheduler))
	if server3.scheduler == nil {
		t.Error("Scheduler not set")
	}
	var result3 int
	err = NewClient(server3).Call(context.Background(), "Add", struct{ A, B int }{A: 5, B: 6}, &result3)
	if err != nil {
		t.Fatalf("Call failed: %v", err)
	}
	if result3 != 11 {
		t.Errorf("Expected 11, got %d", result3)
	}
	server3.Shutdown(context.Background())
}

func TestServer_SchedulerError(t *testing.T) {
	service := &TestService{}

	// Create a very small ants goroutine pool, then close it to simulate scheduling failure
	antsScheduler, err := NewAntsScheduler(1)
	if err != nil {
		t.Fatalf("Failed to create ants scheduler: %v", err)
	}
	// Release the goroutine pool to prevent it from accepting new tasks
	antsScheduler.pool.Release()

	server := NewServer(context.Background(), service, WithScheduler(antsScheduler))
	client := NewClient(server)

	// Try to call, should fail because scheduler is closed
	var result int
	err = client.Call(context.Background(), "Add", struct{ A, B int }{A: 1, B: 2}, &result)
	if err == nil {
		t.Error("Expected error when scheduler is closed, got nil")
	}

	server.Shutdown(context.Background())
}

func TestServer_Call_WithContext(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	var result int
	err := client.Call(context.Background(), "Add", struct{ A, B int }{A: 10, B: 20}, &result)
	if err != nil {
		t.Fatalf("Call failed: %v", err)
	}
	if result != 30 {
		t.Errorf("Expected 30, got %d", result)
	}
}

func TestServer_Call_Subtract(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	var result int
	err := client.Call(context.Background(), "Subtract", struct{ A, B int }{A: 30, B: 15}, &result)
	if err != nil {
		t.Fatalf("Call failed: %v", err)
	}
	if result != 15 {
		t.Errorf("Expected 15, got %d", result)
	}
}

func TestServer_Call_MethodNotFound(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	var result int
	err := client.Call(context.Background(), "NonExistent", struct{}{}, &result)
	if err != ErrMethodNotFound {
		t.Errorf("Expected ErrMethodNotFound, got %v", err)
	}
}

func TestServer_Call_ErrorReturn(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	var result int
	err := client.Call(context.Background(), "ErrorMethod", struct{}{}, &result)
	if err == nil {
		t.Error("Expected error, got nil")
	}
	if err.Error() != "test error" {
		t.Errorf("Expected 'test error', got %v", err)
	}
}

func TestServer_Call_ContextTimeout(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	var result int
	err := client.Call(ctx, "SlowMethod", struct{}{}, &result)
	if err != context.DeadlineExceeded {
		t.Errorf("Expected context.DeadlineExceeded, got %v", err)
	}
}

func TestServer_Call_ContextCancel(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately

	var result int
	err := client.Call(ctx, "Add", struct{ A, B int }{A: 1, B: 2}, &result)
	if err != context.Canceled {
		t.Errorf("Expected context.Canceled, got %v", err)
	}
}

func TestServer_Shutdown(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)

	// Send some calls
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Go(func() {
			var result int
			client.Call(context.Background(), "Add", struct{ A, B int }{A: 1, B: 2}, &result)
		})
	}
	wg.Wait()

	// Graceful shutdown
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := server.Shutdown(ctx)
	if err != nil {
		t.Errorf("Shutdown failed: %v", err)
	}
}

func TestServer_Shutdown_Timeout(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)

	// Send a slow call
	go func() {
		var result int
		client.Call(context.Background(), "SlowMethod", struct{}{}, &result)
	}()

	// Wait for call to start
	time.Sleep(100 * time.Millisecond)

	// Try to shutdown quickly (should timeout)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	err := server.Shutdown(ctx)
	if err != context.DeadlineExceeded {
		t.Errorf("Expected context.DeadlineExceeded, got %v", err)
	}
}

func TestServer_Call_Panic(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	var result int
	err := client.Call(context.Background(), "PanicMethod", struct{}{}, &result)
	if err == nil {
		t.Error("Expected error for panic, got nil")
	}
	if err != ErrCallFailed {
		t.Errorf("Expected ErrCallFailed, got %v", err)
	}
}

func TestServer_Call_InvalidMethodSignature(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	testCases := []struct {
		name   string
		method string
	}{
		{"TooManyParams", "InvalidMethod1"},
		{"WrongReturnType", "InvalidMethod2"},
		{"NoReturn", "InvalidMethod3"},
		{"OnlyReceiver", "InvalidMethod4"},
		{"OnlyReceiverAndContext", "InvalidMethod5"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var result int
			err := client.Call(context.Background(), tc.method, struct{}{}, &result)
			// Invalid method signatures are filtered at initialization, so ErrMethodNotFound is returned
			if err != ErrMethodNotFound {
				t.Errorf("Expected ErrMethodNotFound (invalid methods are filtered at init), got %v", err)
			}
		})
	}
}

func TestServer_Call_InvalidArgsType(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	// Use wrong args type
	var result int
	err := client.Call(context.Background(), "Add", "invalid args", &result)
	if err != ErrInvalidArgs {
		t.Errorf("Expected ErrInvalidArgs, got %v", err)
	}
}

func TestServer_Call_InvalidReplyType(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	// Use wrong reply type (not a pointer)
	var result int
	err := client.Call(context.Background(), "Add", struct{ A, B int }{A: 1, B: 2}, result)
	if err != ErrInvalidReply {
		t.Errorf("Expected ErrInvalidReply, got %v", err)
	}

	// Use wrong reply type (pointer type mismatch)
	var wrongType string
	err = client.Call(context.Background(), "Add", struct{ A, B int }{A: 1, B: 2}, &wrongType)
	if err != ErrInvalidReply {
		t.Errorf("Expected ErrInvalidReply, got %v", err)
	}
}

func TestServer_Call_WithSliceArgs(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	var result int
	err := client.Call(context.Background(), "SumSlice", []int{1, 2, 3, 4, 5}, &result)
	if err != nil {
		t.Fatalf("Call failed: %v", err)
	}
	if result != 15 {
		t.Errorf("Expected 15, got %d", result)
	}

	// Test empty slice
	var result2 int
	err = client.Call(context.Background(), "SumSlice", []int{}, &result2)
	if err != nil {
		t.Fatalf("Call failed: %v", err)
	}
	if result2 != 0 {
		t.Errorf("Expected 0, got %d", result2)
	}
}

func TestServer_Call_WithMapArgs(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	var result int
	args := map[string]int{
		"a": 10,
		"b": 20,
		"c": 30,
	}
	err := client.Call(context.Background(), "ProcessMap", args, &result)
	if err != nil {
		t.Fatalf("Call failed: %v", err)
	}
	if result != 60 {
		t.Errorf("Expected 60, got %d", result)
	}

	// Test empty map
	var result2 int
	err = client.Call(context.Background(), "ProcessMap", map[string]int{}, &result2)
	if err != nil {
		t.Fatalf("Call failed: %v", err)
	}
	if result2 != 0 {
		t.Errorf("Expected 0, got %d", result2)
	}
}

func TestServer_Call_WithSliceReply(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	var result []int
	err := client.Call(context.Background(), "ReturnSlice", struct{ Count int }{Count: 5}, &result)
	if err != nil {
		t.Fatalf("Call failed: %v", err)
	}
	if len(result) != 5 {
		t.Errorf("Expected length 5, got %d", len(result))
	}
	expected := []int{1, 2, 3, 4, 5}
	for i, v := range result {
		if v != expected[i] {
			t.Errorf("Expected %d at index %d, got %d", expected[i], i, v)
		}
	}
}

func TestServer_Call_WithMapReply(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	var result map[string]int
	err := client.Call(context.Background(), "ReturnMap", struct{ Keys []string }{Keys: []string{"a", "b", "c"}}, &result)
	if err != nil {
		t.Fatalf("Call failed: %v", err)
	}
	if len(result) != 3 {
		t.Errorf("Expected length 3, got %d", len(result))
	}
	if result["a"] != 1 || result["b"] != 2 || result["c"] != 3 {
		t.Errorf("Expected map values {a:1, b:2, c:3}, got %v", result)
	}
}

func TestServer_Call_WithNilArgs(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	// Test nil args (using pointer type, nil is a valid value)
	var result int
	err := client.Call(context.Background(), "HandleNilArgs", (*struct{})(nil), &result)
	if err != nil {
		t.Fatalf("Call failed: %v", err)
	}
	if result != 42 {
		t.Errorf("Expected 42, got %d", result)
	}
}

func TestServer_Call_InvalidArgs_Nil(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	// For non-pointer types, nil should be invalid
	var result int
	err := client.Call(context.Background(), "Add", nil, &result)
	if err != ErrInvalidArgs {
		t.Errorf("Expected ErrInvalidArgs for nil args, got %v", err)
	}
}

func TestServer_Call_InvalidArgs_WrongSliceType(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	// Use wrong slice type
	var result int
	err := client.Call(context.Background(), "SumSlice", []string{"a", "b"}, &result)
	if err != ErrInvalidArgs {
		t.Errorf("Expected ErrInvalidArgs for wrong slice type, got %v", err)
	}
}

func TestServer_Call_InvalidArgs_WrongMapType(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	// Use wrong map type
	var result int
	err := client.Call(context.Background(), "ProcessMap", map[int]string{1: "a"}, &result)
	if err != ErrInvalidArgs {
		t.Errorf("Expected ErrInvalidArgs for wrong map type, got %v", err)
	}
}

func TestServer_Call_InvalidReply_Nil(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	// reply is nil
	err := client.Call(context.Background(), "Add", struct{ A, B int }{A: 1, B: 2}, nil)
	if err != ErrInvalidReply {
		t.Errorf("Expected ErrInvalidReply for nil reply, got %v", err)
	}
}

func TestServer_Call_InvalidReply_WrongSliceType(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	// Use wrong slice type as reply
	var result []string
	err := client.Call(context.Background(), "ReturnSlice", struct{ Count int }{Count: 5}, &result)
	if err != ErrInvalidReply {
		t.Errorf("Expected ErrInvalidReply for wrong slice type, got %v", err)
	}
}

func TestServer_Call_InvalidReply_WrongMapType(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	// Use wrong map type as reply
	var result map[int]string
	err := client.Call(context.Background(), "ReturnMap", struct{ Keys []string }{Keys: []string{"a"}}, &result)
	if err != ErrInvalidReply {
		t.Errorf("Expected ErrInvalidReply for wrong map type, got %v", err)
	}
}

func TestServer_Call_InvalidReply_NonPointer(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	// reply is not a pointer (slice)
	var result []int
	err := client.Call(context.Background(), "ReturnSlice", struct{ Count int }{Count: 5}, result)
	if err != ErrInvalidReply {
		t.Errorf("Expected ErrInvalidReply for non-pointer slice, got %v", err)
	}

	// reply is not a pointer (map)
	var result2 map[string]int
	err = client.Call(context.Background(), "ReturnMap", struct{ Keys []string }{Keys: []string{"a"}}, result2)
	if err != ErrInvalidReply {
		t.Errorf("Expected ErrInvalidReply for non-pointer map, got %v", err)
	}
}

func TestServer_ConcurrentCalls(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	const numCalls = 100
	var wg sync.WaitGroup
	results := make(chan int, numCalls)

	for i := 0; i < numCalls; i++ {
		a, b := i, i+1
		wg.Go(func() {
			var result int
			err := client.Call(context.Background(), "Add", struct{ A, B int }{A: a, B: b}, &result)
			if err != nil {
				t.Errorf("Call failed: %v", err)
				return
			}
			results <- result
		})
	}

	wg.Wait()
	close(results)

	count := 0
	for result := range results {
		count++
		if result%2 != 1 { // i + (i+1) = 2i+1 should be odd
			t.Errorf("Unexpected result: %d", result)
		}
	}

	if count != numCalls {
		t.Errorf("Expected %d results, got %d", numCalls, count)
	}
}

// ============================================================================
// Client Tests
// ============================================================================

func TestNewClient(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	if client == nil {
		t.Fatal("NewClient returned nil")
	}
	defer server.Shutdown(context.Background())
}

func TestNewClient_NilServer(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Error("Expected panic for nil server")
		}
	}()
	NewClient(nil)
}

func TestClient_Call_InvalidMethodName(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	var result int
	err := client.Call(context.Background(), "", struct{}{}, &result)
	if err != ErrInvalidMethodName {
		t.Errorf("Expected ErrInvalidMethodName, got %v", err)
	}
}

func TestClient_Call_NilReply(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	err := client.Call(context.Background(), "Add", struct{ A, B int }{A: 1, B: 2}, nil)
	if err != ErrInvalidReply {
		t.Errorf("Expected ErrInvalidReply, got %v", err)
	}
}

func TestClient_Go(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	var result int
	call := client.Go(context.Background(), "Add", struct{ A, B int }{A: 5, B: 7}, &result)

	// Wait for result
	select {
	case <-call.Done:
		if call.Error != nil {
			t.Fatalf("Call failed: %v", call.Error)
		}
		if result != 12 {
			t.Errorf("Expected 12, got %d", result)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Call timeout")
	}
}

func TestClient_Go_ContextCancel(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately

	var result int
	call := client.Go(ctx, "Add", struct{ A, B int }{A: 1, B: 2}, &result)

	// Wait for result
	select {
	case <-call.Done:
		if call.Error != context.Canceled {
			t.Errorf("Expected context.Canceled, got %v", call.Error)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("Call timeout")
	}
}

func TestClient_Go_Concurrent(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	const numCalls = 50
	calls := make([]*Call, numCalls)
	results := make([]int, numCalls)

	// Send all asynchronous calls
	for i := 0; i < numCalls; i++ {
		calls[i] = client.Go(context.Background(), "Add", struct{ A, B int }{A: i, B: i + 1}, &results[i])
	}

	// Wait for all calls to complete
	for i, call := range calls {
		select {
		case <-call.Done:
			if call.Error != nil {
				t.Errorf("Call %d failed: %v", i, call.Error)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("Call %d timeout", i)
		}
	}

	// Verify results
	for i, result := range results {
		expected := i + (i + 1)
		if result != expected {
			t.Errorf("Call %d: expected %d, got %d", i, expected, result)
		}
	}
}

func TestClient_Call_AfterShutdown(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)

	// Shutdown Server
	server.Shutdown(context.Background())

	// Try to call after shutdown
	var result int
	err := client.Call(context.Background(), "Add", struct{ A, B int }{A: 1, B: 2}, &result)
	if err != ErrServerClosed {
		t.Errorf("Expected ErrServerClosed, got %v", err)
	}
}

func TestClient_Go_AfterShutdown(t *testing.T) {
	server := NewServer(context.Background(), &TestService{})
	client := NewClient(server)

	// Shutdown Server
	server.Shutdown(context.Background())

	// Try to call after shutdown
	var result int
	call := client.Go(context.Background(), "Add", struct{ A, B int }{A: 1, B: 2}, &result)
	<-call.Done
	if call.Error != ErrServerClosed {
		t.Errorf("Expected ErrServerClosed, got %v", call.Error)
	}
}
