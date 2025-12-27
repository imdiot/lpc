package lpc

import (
	"github.com/panjf2000/ants/v2"
)

// Scheduler is the scheduler interface for executing tasks
type Scheduler interface {
	// Schedule schedules and executes a task
	// Returns an error if scheduling fails (e.g., goroutine pool is full)
	Schedule(task func()) error
}

// SequentialScheduler is a sequential non-concurrent scheduler
// All tasks are executed sequentially in the current goroutine
type SequentialScheduler struct{}

// NewSequentialScheduler creates a sequential scheduler
func NewSequentialScheduler() *SequentialScheduler {
	return &SequentialScheduler{}
}

// Schedule executes tasks sequentially
func (s *SequentialScheduler) Schedule(task func()) error {
	task()
	return nil
}

// GoScheduler is a simple Go concurrent scheduler
// Each task is executed in a separate goroutine
type GoScheduler struct{}

// NewGoScheduler creates a Go concurrent scheduler
func NewGoScheduler() *GoScheduler {
	return &GoScheduler{}
}

// Schedule executes tasks concurrently using go keyword
func (s *GoScheduler) Schedule(task func()) error {
	go task()
	return nil
}

// AntsScheduler is a scheduler using ants goroutine pool
// Limits concurrency through goroutine pool, suitable for high concurrency scenarios
type AntsScheduler struct {
	pool *ants.Pool
}

// NewAntsScheduler creates an ants goroutine pool scheduler
// size is the size of the goroutine pool, limiting maximum concurrency
func NewAntsScheduler(size int) (*AntsScheduler, error) {
	pool, err := ants.NewPool(size)
	if err != nil {
		return nil, err
	}
	return &AntsScheduler{pool: pool}, nil
}

// Schedule executes tasks using ants goroutine pool
// Returns an error if the goroutine pool is full
func (s *AntsScheduler) Schedule(task func()) error {
	return s.pool.Submit(task)
}

// Release releases goroutine pool resources
// User needs to call this method after Server Shutdown to release resources
func (s *AntsScheduler) Release() {
	s.pool.Release()
}
