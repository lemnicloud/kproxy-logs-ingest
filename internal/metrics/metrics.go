// Package metrics counts collector activity. The HTTP endpoint is optional.
package metrics

import (
	"fmt"
	"net/http"
	"sync/atomic"
	"time"
)

// Stats is the process-wide counters.
type Stats struct {
	Read        atomic.Int64
	Delivered   atomic.Int64
	Invalid     atomic.Int64
	Retries     atomic.Int64
	HTTPFailed  atomic.Int64
	Buffered    atomic.Int64
	BufferedB   atomic.Int64
	Offset      atomic.Int64
	LatencyNano atomic.Int64
	LatencyN    atomic.Int64
	LastOK      atomic.Int64
}

// Observe records one successful delivery.
func (s *Stats) Observe(latency time.Duration, records int) {
	s.Delivered.Add(int64(records))
	s.LatencyNano.Add(int64(latency))
	s.LatencyN.Add(1)
	s.LastOK.Store(time.Now().UnixNano())
}

// Serve writes a plain text snapshot. It is not a Prometheus server.
func (s *Stats) Serve(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	fmt.Fprintf(w, "records_read %d\n", s.Read.Load())
	fmt.Fprintf(w, "records_delivered %d\n", s.Delivered.Load())
	fmt.Fprintf(w, "records_invalid %d\n", s.Invalid.Load())
	fmt.Fprintf(w, "retries %d\n", s.Retries.Load())
	fmt.Fprintf(w, "http_failed %d\n", s.HTTPFailed.Load())
	fmt.Fprintf(w, "buffered_records %d\n", s.Buffered.Load())
	fmt.Fprintf(w, "buffered_bytes %d\n", s.BufferedB.Load())
	fmt.Fprintf(w, "source_offset %d\n", s.Offset.Load())
	n := s.LatencyN.Load()
	var avg int64
	if n > 0 {
		avg = s.LatencyNano.Load() / n
	}
	fmt.Fprintf(w, "delivery_latency_ns %d\n", avg)
	fmt.Fprintf(w, "last_delivery_unix_nano %d\n", s.LastOK.Load())
}
