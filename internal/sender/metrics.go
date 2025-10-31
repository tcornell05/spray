package sender

import (
	"fmt"
	"sync"
	"time"
)

// Metrics tracks request statistics
type Metrics struct {
	mu sync.Mutex

	totalRequests   int64
	successRequests int64
	failedRequests  int64

	totalLatency time.Duration
	minLatency   time.Duration
	maxLatency   time.Duration

	startTime time.Time
}

// NewMetrics creates a new metrics tracker
func NewMetrics() *Metrics {
	return &Metrics{
		startTime:  time.Now(),
		minLatency: time.Duration(1<<63 - 1), // Max duration
	}
}

// Record records a request result
func (m *Metrics) Record(success bool, latency time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.totalRequests++
	m.totalLatency += latency

	if success {
		m.successRequests++
	} else {
		m.failedRequests++
	}

	if latency < m.minLatency {
		m.minLatency = latency
	}
	if latency > m.maxLatency {
		m.maxLatency = latency
	}
}

// PrintProgress prints current progress
func (m *Metrics) PrintProgress() {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.totalRequests == 0 {
		return
	}

	elapsed := time.Since(m.startTime)
	actualRPS := float64(m.totalRequests) / elapsed.Seconds()
	successRate := float64(m.successRequests) / float64(m.totalRequests) * 100
	avgLatency := m.totalLatency / time.Duration(m.totalRequests)

	fmt.Printf("\r[%s] Requests: %d | Success: %d (%.1f%%) | Failed: %d | RPS: %.1f | Avg Latency: %s",
		formatDuration(elapsed),
		m.totalRequests,
		m.successRequests,
		successRate,
		m.failedRequests,
		actualRPS,
		avgLatency.Round(time.Millisecond),
	)
}

// PrintSummary prints final summary
func (m *Metrics) PrintSummary() {
	m.mu.Lock()
	defer m.mu.Unlock()

	fmt.Println("\n\n=== Summary ===")

	elapsed := time.Since(m.startTime)
	actualRPS := float64(m.totalRequests) / elapsed.Seconds()
	successRate := float64(m.successRequests) / float64(m.totalRequests) * 100

	fmt.Printf("Total Duration: %s\n", formatDuration(elapsed))
	fmt.Printf("Total Requests: %d\n", m.totalRequests)
	fmt.Printf("Successful: %d (%.2f%%)\n", m.successRequests, successRate)
	fmt.Printf("Failed: %d (%.2f%%)\n", m.failedRequests, 100-successRate)
	fmt.Printf("Actual RPS: %.2f\n", actualRPS)

	if m.totalRequests > 0 {
		avgLatency := m.totalLatency / time.Duration(m.totalRequests)
		fmt.Printf("\nLatency:\n")
		fmt.Printf("  Min: %s\n", m.minLatency.Round(time.Millisecond))
		fmt.Printf("  Avg: %s\n", avgLatency.Round(time.Millisecond))
		fmt.Printf("  Max: %s\n", m.maxLatency.Round(time.Millisecond))
	}
}

func formatDuration(d time.Duration) string {
	d = d.Round(time.Second)
	h := d / time.Hour
	d -= h * time.Hour
	m := d / time.Minute
	d -= m * time.Minute
	s := d / time.Second

	if h > 0 {
		return fmt.Sprintf("%dh%dm%ds", h, m, s)
	} else if m > 0 {
		return fmt.Sprintf("%dm%ds", m, s)
	}
	return fmt.Sprintf("%ds", s)
}
