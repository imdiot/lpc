package lpc

import (
	"context"
	"reflect"
	"sync"
	"time"
)

const (
	// DefaultChannelSize is the default buffer size for the call channel
	DefaultChannelSize = 128
	// DefaultShutdownTimeout is the default timeout for graceful shutdown
	DefaultShutdownTimeout = 1 * time.Second
)

// service caches service instance and method information
type service struct {
	rcvr   reflect.Value
	method map[string]*methodType
}

// methodType caches reflection information for a single method
type methodType struct {
	method    reflect.Method
	argType   reflect.Type
	replyType reflect.Type
}

// Option is a function type for Server configuration options
type Option func(*serverOptions)

// serverOptions contains internal Server configuration options
type serverOptions struct {
	channelSize int
	scheduler   Scheduler
}

// WithChannelSize sets the buffer size for the call channel
func WithChannelSize(size int) Option {
	return func(opts *serverOptions) {
		opts.channelSize = size
	}
}

// WithScheduler sets the task scheduler
func WithScheduler(scheduler Scheduler) Option {
	return func(opts *serverOptions) {
		opts.scheduler = scheduler
	}
}

// Server represents an LPC server that holds a single service instance
type Server struct {
	ctx       context.Context
	svc       *service
	callChan  chan *Call
	scheduler Scheduler
	wg        sync.WaitGroup // tracks all in-flight requests
	closeOnce sync.Once
}

// NewServer creates a new Server instance
// ctx controls the Server's lifecycle, graceful shutdown is triggered when ctx is cancelled
// rcvr is the service instance, must be non-nil, Server will scan and cache all LPC-compliant methods
// opts are optional configurations for customizing channel size and scheduler
func NewServer(ctx context.Context, rcvr any, opts ...Option) *Server {
	if rcvr == nil {
		panic("lpc: service cannot be nil")
	}

	// Apply default configuration
	options := &serverOptions{
		channelSize: DefaultChannelSize,
		scheduler:   NewGoScheduler(), // default to Go concurrent scheduler
	}

	// Apply user-provided options
	for _, opt := range opts {
		opt(options)
	}

	s := &Server{
		callChan:  make(chan *Call, options.channelSize),
		ctx:       ctx,
		scheduler: options.scheduler,
	}
	s.svc = register(rcvr)
	go s.serve()
	return s
}

// Shutdown gracefully shuts down the Server
// Closes the channel to stop accepting new calls, waits for all in-flight calls to complete
// ctx is used for timeout control, returns an error if timeout occurs
// Note: Scheduler resources are managed by the user, Server does not clean them up
func (s *Server) Shutdown(ctx context.Context) error {
	var err error
	s.closeOnce.Do(func() {
		// 1. Close channel to stop accepting new calls
		close(s.callChan)

		// 2. Wait for all in-flight calls to complete
		done := make(chan struct{})
		go func() {
			s.wg.Wait()
			close(done)
		}()

		select {
		case <-done:
			// All requests completed
		case <-ctx.Done():
			err = ctx.Err()
			return
		}
	})
	return err
}

// serve receives calls from channel and processes them
// Runs in a separate goroutine, continuously processes all LPC calls until channel is closed or ctx is cancelled
func (s *Server) serve() {
	for {
		select {
		case call, ok := <-s.callChan:
			if !ok {
				// Channel closed, stop serving
				return
			}
			// Use scheduler to execute task
			if err := s.scheduler.Schedule(func() {
				s.handleCall(call)
			}); err != nil {
				// Scheduling failed (e.g., goroutine pool is full), set error and notify caller
				call.Error = err
				call.Done <- call
			}
		case <-s.ctx.Done():
			// Context cancelled, use default timeout for graceful shutdown
			shutdownCtx, cancel := context.WithTimeout(context.Background(), DefaultShutdownTimeout)
			defer cancel()
			s.Shutdown(shutdownCtx)
			return
		}
	}
}

// handleCall executes the actual reflection call
// Validates parameter types, executes method call, handles errors and panics, and notifies call completion
func (s *Server) handleCall(call *Call) {
	s.wg.Add(1)
	defer s.wg.Done()

	defer func() {
		// Catch panic and convert to error
		if r := recover(); r != nil {
			if err, ok := r.(error); ok {
				call.Error = err
			} else {
				call.Error = ErrCallFailed
			}
		}
		// Notify call completion
		call.Done <- call
	}()

	mt, ok := s.svc.method[call.Method]
	if !ok {
		call.Error = ErrMethodNotFound
		return
	}

	// Validate args parameter type
	argsValue := reflect.ValueOf(call.Args)
	if !argsValue.IsValid() {
		call.Error = ErrInvalidArgs
		return
	}
	if !argsValue.Type().AssignableTo(mt.argType) {
		call.Error = ErrInvalidArgs
		return
	}

	// Validate reply parameter type (must be a pointer and type must match)
	replyValue := reflect.ValueOf(call.Reply)
	if replyValue.Kind() != reflect.Ptr || !replyValue.Type().AssignableTo(mt.replyType) {
		call.Error = ErrInvalidReply
		return
	}

	// Prepare call arguments: receiver + context + args + reply
	ctx := call.Ctx
	if ctx == nil {
		ctx = context.Background()
	}
	inArgs := make([]reflect.Value, 4)
	inArgs[0] = s.svc.rcvr
	inArgs[1] = reflect.ValueOf(ctx)
	inArgs[2] = argsValue
	inArgs[3] = replyValue

	// Execute reflection call
	results := mt.method.Func.Call(inArgs)
	// Handle returned error
	if len(results) > 0 && !results[0].IsNil() {
		call.Error = results[0].Interface().(error)
	}
}

// register registers the service and builds service information
// Pre-parses and caches all LPC-compliant methods
func register(rcvr any) *service {
	s := new(service)
	s.rcvr = reflect.ValueOf(rcvr)
	s.method = suitableMethods(reflect.TypeOf(rcvr))
	return s
}

// suitableMethods returns a map of LPC-compliant methods
// Methods must satisfy the following conditions:
//  1. Method name starts with uppercase (exported method)
//  2. Return value must be error
//  3. Parameters must be: receiver + context.Context + args + reply (4 parameters total)
//  4. reply must be a pointer type
func suitableMethods(typ reflect.Type) map[string]*methodType {
	methods := make(map[string]*methodType)
	for m := 0; m < typ.NumMethod(); m++ {
		method := typ.Method(m)
		mtype := method.Type
		mname := method.Name

		// Method must be exported
		if !isExported(mname) {
			continue
		}

		// Method must return exactly one error
		if mtype.NumOut() != 1 || mtype.Out(0) != errorType {
			continue
		}

		// Validate parameter count: must be receiver + context + args + reply = 4
		numIn := mtype.NumIn()
		if numIn != 4 {
			continue
		}

		// First parameter must be context.Context
		if mtype.In(1) != contextType {
			continue
		}

		// Get args type (index 2)
		argType := mtype.In(2)
		if !isExportedOrBuiltinType(argType) {
			continue
		}

		// Get reply type (index 3, must be a pointer)
		replyType := mtype.In(3)
		if replyType.Kind() != reflect.Ptr {
			continue
		}
		if !isExportedOrBuiltinType(replyType) {
			continue
		}

		methods[mname] = &methodType{
			method:    method,
			argType:   argType,
			replyType: replyType,
		}
	}
	return methods
}
