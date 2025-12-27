package lpc

import (
	"context"
	"errors"
	"reflect"
)

// Package-level variables: reflection type cache for performance
var (
	errorType   = reflect.TypeOf((*error)(nil)).Elem()
	contextType = reflect.TypeOf((*context.Context)(nil)).Elem()
)

// LPC error definitions
var (
	ErrCallFailed             = errors.New("lpc: call failed")
	ErrInvalidArgs            = errors.New("lpc: invalid args")
	ErrInvalidMethodName      = errors.New("lpc: invalid method name")
	ErrInvalidMethodSignature = errors.New("lpc: invalid method signature")
	ErrInvalidReply           = errors.New("lpc: invalid reply (must be a pointer)")
	ErrMethodNotFound         = errors.New("lpc: method not found")
	ErrServerClosed           = errors.New("lpc: server is closed")
)

// Call represents a single LPC call
type Call struct {
	Method string          // Method name
	Ctx    context.Context // Context for timeout and cancellation control
	Args   any             // Request parameter
	Reply  any             // Response result, must be a pointer type
	Error  error           // Error information
	Done   chan *Call      // Completion notification channel, Call will be sent to this channel when call completes
}

// isExported checks if a name is exported (starts with uppercase)
func isExported(name string) bool {
	return len(name) > 0 && name[0] >= 'A' && name[0] <= 'Z'
}

// isExportedOrBuiltinType checks if a type is exported or built-in
// Used to validate if method parameters and return values comply with LPC specification
func isExportedOrBuiltinType(t reflect.Type) bool {
	for t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	return isExported(t.Name()) || t.PkgPath() == ""
}
