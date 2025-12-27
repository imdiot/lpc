package lpc

import "context"

// Client represents an LPC client for sending call requests to Server
type Client struct {
	callChan chan *Call
}

// NewClient creates a new Client instance
// server must be non-nil, Client holds a reference to Server's callChan for sending calls
func NewClient(server *Server) *Client {
	if server == nil {
		panic("lpc: server cannot be nil")
	}
	return &Client{
		callChan: server.callChan,
	}
}

// Go asynchronously calls a service method
// Returns Call immediately, caller can wait for result via call.Done
// ctx is used for timeout and cancellation control
// method is the method name to call
// args is the request parameter
// reply is the response result, must be a pointer type
func (c *Client) Go(ctx context.Context, method string, args any, reply any) *Call {
	call := &Call{
		Method: method,
		Args:   args,
		Reply:  reply,
		Done:   make(chan *Call, 1),
		Ctx:    ctx,
	}

	// Parameter validation
	if method == "" {
		call.Error = ErrInvalidMethodName
		call.Done <- call
		return call
	}
	if reply == nil {
		call.Error = ErrInvalidReply
		call.Done <- call
		return call
	}

	// Check if context is already cancelled
	select {
	case <-ctx.Done():
		call.Error = ctx.Err()
		call.Done <- call
		return call
	default:
	}

	// Send Call to Server, set error if ctx is cancelled or channel is closed
	func() {
		defer func() {
			if r := recover(); r != nil {
				// Channel closed, set error
				call.Error = ErrServerClosed
				call.Done <- call
			}
		}()
		select {
		case c.callChan <- call:
			// Successfully sent to Server
		case <-ctx.Done():
			// Context cancelled
			call.Error = ctx.Err()
			call.Done <- call
		}
	}()

	return call
}

// Call synchronously calls a service method
// Blocks until method call completes or Context is cancelled
// ctx is used for timeout and cancellation control
// method is the method name to call
// args is the request parameter
// reply is the response result, must be a pointer type
func (c *Client) Call(ctx context.Context, method string, args any, reply any) error {
	call := c.Go(ctx, method, args, reply)

	// Wait for Server to process, also check if ctx is cancelled
	select {
	case <-call.Done:
		return call.Error
	case <-ctx.Done():
		return ctx.Err()
	}
}
