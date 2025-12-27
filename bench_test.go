package lpc

import (
	"context"
	"fmt"
	"sync"
	"testing"
)

// BenchmarkService is a service for performance testing
type BenchmarkService struct{}

func (s *BenchmarkService) Add(ctx context.Context, args struct{ A, B int }, reply *int) error {
	*reply = args.A + args.B
	return nil
}

func BenchmarkServer_Call(b *testing.B) {
	server := NewServer(context.Background(), &BenchmarkService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var result int
		for pb.Next() {
			err := client.Call(context.Background(), "Add", struct{ A, B int }{A: 1, B: 2}, &result)
			if err != nil {
				b.Fatalf("Call failed: %v", err)
			}
		}
	})
}

func BenchmarkServer_Go(b *testing.B) {
	server := NewServer(context.Background(), &BenchmarkService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var result int
		for pb.Next() {
			call := client.Go(context.Background(), "Add", struct{ A, B int }{A: 1, B: 2}, &result)
			<-call.Done
			if call.Error != nil {
				b.Fatalf("Call failed: %v", call.Error)
			}
		}
	})
}

func BenchmarkServer_ConcurrentCalls(b *testing.B) {
	server := NewServer(context.Background(), &BenchmarkService{})
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var wg sync.WaitGroup
		for pb.Next() {
			wg.Go(func() {
				var result int
				client.Call(context.Background(), "Add", struct{ A, B int }{A: 1, B: 2}, &result)
			})
		}
		wg.Wait()
	})
}

func BenchmarkDirectCall(b *testing.B) {
	service := &BenchmarkService{}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var result int
		for pb.Next() {
			service.Add(context.Background(), struct{ A, B int }{A: 1, B: 2}, &result)
		}
	})
}

// Comparison test: direct call vs LPC call
func BenchmarkDirectVsLPC(b *testing.B) {
	service := &BenchmarkService{}
	server := NewServer(context.Background(), service)
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	b.Run("Direct", func(b *testing.B) {
		b.ResetTimer()
		var result int
		for i := 0; i < b.N; i++ {
			service.Add(context.Background(), struct{ A, B int }{A: 1, B: 2}, &result)
		}
	})

	b.Run("LPC", func(b *testing.B) {
		b.ResetTimer()
		var result int
		for i := 0; i < b.N; i++ {
			client.Call(context.Background(), "Add", struct{ A, B int }{A: 1, B: 2}, &result)
		}
	})
}

// BenchmarkConcurrency tests performance at different concurrency levels
func BenchmarkConcurrency(b *testing.B) {
	concurrencies := []int{1, 2, 4, 8, 16, 32, 64, 128}

	for _, concurrency := range concurrencies {
		b.Run(fmt.Sprintf("Concurrency%d", concurrency), func(b *testing.B) {
			server := NewServer(context.Background(), &BenchmarkService{})
			client := NewClient(server)
			defer server.Shutdown(context.Background())

			b.ResetTimer()
			b.SetParallelism(concurrency)
			b.RunParallel(func(pb *testing.PB) {
				var result int
				for pb.Next() {
					err := client.Call(context.Background(), "Add", struct{ A, B int }{A: 1, B: 2}, &result)
					if err != nil {
						b.Fatalf("Call failed: %v", err)
					}
				}
			})
		})
	}
}

// BenchmarkScheduler_Sequential tests the performance of sequential scheduler
func BenchmarkScheduler_Sequential(b *testing.B) {
	scheduler := NewSequentialScheduler()
	server := NewServer(context.Background(), &BenchmarkService{}, WithScheduler(scheduler))
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var result int
		for pb.Next() {
			err := client.Call(context.Background(), "Add", struct{ A, B int }{A: 1, B: 2}, &result)
			if err != nil {
				b.Fatalf("Call failed: %v", err)
			}
		}
	})
}

// BenchmarkScheduler_Go tests the performance of Go scheduler
func BenchmarkScheduler_Go(b *testing.B) {
	scheduler := NewGoScheduler()
	server := NewServer(context.Background(), &BenchmarkService{}, WithScheduler(scheduler))
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var result int
		for pb.Next() {
			err := client.Call(context.Background(), "Add", struct{ A, B int }{A: 1, B: 2}, &result)
			if err != nil {
				b.Fatalf("Call failed: %v", err)
			}
		}
	})
}

// BenchmarkScheduler_Ants tests the performance of Ants scheduler
func BenchmarkScheduler_Ants(b *testing.B) {
	scheduler, err := NewAntsScheduler(100)
	if err != nil {
		b.Fatalf("Failed to create AntsScheduler: %v", err)
	}
	server := NewServer(context.Background(), &BenchmarkService{}, WithScheduler(scheduler))
	client := NewClient(server)
	defer server.Shutdown(context.Background())

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var result int
		for pb.Next() {
			err := client.Call(context.Background(), "Add", struct{ A, B int }{A: 1, B: 2}, &result)
			if err != nil {
				b.Fatalf("Call failed: %v", err)
			}
		}
	})
}

// BenchmarkScheduler_Comparison compares performance of different schedulers
func BenchmarkScheduler_Comparison(b *testing.B) {
	// Sequential scheduler
	b.Run("Sequential", func(b *testing.B) {
		scheduler := NewSequentialScheduler()
		server := NewServer(context.Background(), &BenchmarkService{}, WithScheduler(scheduler))
		client := NewClient(server)
		defer server.Shutdown(context.Background())

		b.ResetTimer()
		var result int
		for i := 0; i < b.N; i++ {
			err := client.Call(context.Background(), "Add", struct{ A, B int }{A: 1, B: 2}, &result)
			if err != nil {
				b.Fatalf("Call failed: %v", err)
			}
		}
	})

	// Go scheduler
	b.Run("Go", func(b *testing.B) {
		scheduler := NewGoScheduler()
		server := NewServer(context.Background(), &BenchmarkService{}, WithScheduler(scheduler))
		client := NewClient(server)
		defer server.Shutdown(context.Background())

		b.ResetTimer()
		var result int
		for i := 0; i < b.N; i++ {
			err := client.Call(context.Background(), "Add", struct{ A, B int }{A: 1, B: 2}, &result)
			if err != nil {
				b.Fatalf("Call failed: %v", err)
			}
		}
	})

	// Ants scheduler (small pool)
	b.Run("Ants-10", func(b *testing.B) {
		scheduler, err := NewAntsScheduler(10)
		if err != nil {
			b.Fatalf("Failed to create AntsScheduler: %v", err)
		}
		server := NewServer(context.Background(), &BenchmarkService{}, WithScheduler(scheduler))
		client := NewClient(server)
		defer server.Shutdown(context.Background())

		b.ResetTimer()
		var result int
		for i := 0; i < b.N; i++ {
			err := client.Call(context.Background(), "Add", struct{ A, B int }{A: 1, B: 2}, &result)
			if err != nil {
				b.Fatalf("Call failed: %v", err)
			}
		}
	})

	// Ants scheduler (medium pool)
	b.Run("Ants-100", func(b *testing.B) {
		scheduler, err := NewAntsScheduler(100)
		if err != nil {
			b.Fatalf("Failed to create AntsScheduler: %v", err)
		}
		server := NewServer(context.Background(), &BenchmarkService{}, WithScheduler(scheduler))
		client := NewClient(server)
		defer server.Shutdown(context.Background())

		b.ResetTimer()
		var result int
		for i := 0; i < b.N; i++ {
			err := client.Call(context.Background(), "Add", struct{ A, B int }{A: 1, B: 2}, &result)
			if err != nil {
				b.Fatalf("Call failed: %v", err)
			}
		}
	})

	// Ants scheduler (large pool)
	b.Run("Ants-1000", func(b *testing.B) {
		scheduler, err := NewAntsScheduler(1000)
		if err != nil {
			b.Fatalf("Failed to create AntsScheduler: %v", err)
		}
		server := NewServer(context.Background(), &BenchmarkService{}, WithScheduler(scheduler))
		client := NewClient(server)
		defer server.Shutdown(context.Background())

		b.ResetTimer()
		var result int
		for i := 0; i < b.N; i++ {
			err := client.Call(context.Background(), "Add", struct{ A, B int }{A: 1, B: 2}, &result)
			if err != nil {
				b.Fatalf("Call failed: %v", err)
			}
		}
	})
}

// BenchmarkScheduler_Concurrency tests performance of different schedulers at different concurrency levels
func BenchmarkScheduler_Concurrency(b *testing.B) {
	concurrencies := []int{1, 2, 4, 8, 16, 32, 64, 128}
	schedulers := map[string]func() Scheduler{
		"Sequential": func() Scheduler { return NewSequentialScheduler() },
		"Go":         func() Scheduler { return NewGoScheduler() },
		"Ants-10":    func() Scheduler { s, _ := NewAntsScheduler(10); return s },
		"Ants-100":   func() Scheduler { s, _ := NewAntsScheduler(100); return s },
	}

	for name, newScheduler := range schedulers {
		for _, concurrency := range concurrencies {
			b.Run(fmt.Sprintf("%s-Concurrency%d", name, concurrency), func(b *testing.B) {
				scheduler := newScheduler()
				server := NewServer(context.Background(), &BenchmarkService{}, WithScheduler(scheduler))
				client := NewClient(server)
				defer server.Shutdown(context.Background())

				b.ResetTimer()
				b.SetParallelism(concurrency)
				b.RunParallel(func(pb *testing.PB) {
					var result int
					for pb.Next() {
						err := client.Call(context.Background(), "Add", struct{ A, B int }{A: 1, B: 2}, &result)
						if err != nil {
							b.Fatalf("Call failed: %v", err)
						}
					}
				})
			})
		}
	}
}
