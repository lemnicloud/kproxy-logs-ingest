// Package batch groups records by tenant.
//
// One goroutine owns the buffers. There is no goroutine per tenant. A tenant
// is created when its first record arrives and dropped when its buffer is
// flushed. A flush happens at max records, max bytes, or flush interval,
// whichever comes first.
package batch

import (
	"context"
	"sync"
	"time"
)

// Item is one durable record.
type Item struct {
	Account uint32
	Body    []byte
	Seg     uint64
	Off     int64
	Frame   int
}

// Batch is one HTTP request, for a single account.
type Batch struct {
	Account uint32
	Bodies  [][]byte
	Seg     []uint64
	Off     []int64
	Frame   []int
	Bytes   int
}

// Grouper collects items into batches.
type Grouper struct {
	maxRecords int
	maxBytes   int
	flushEvery time.Duration
	mu         sync.Mutex
	tenants    map[uint32]*buf
	out        chan Batch
}

type buf struct {
	items []Item
	bytes int
	since time.Time
}

// New starts the grouper. out is closed when ctx is cancelled and buffers are flushed.
func New(maxRecords, maxBytes int, flushEvery time.Duration, outCap int) *Grouper {
	if outCap < 1 {
		outCap = 1
	}
	return &Grouper{
		maxRecords: maxRecords,
		maxBytes:   maxBytes,
		flushEvery: flushEvery,
		tenants:    map[uint32]*buf{},
		out:        make(chan Batch, outCap),
	}
}

// Out receives ready batches.
func (g *Grouper) Out() <-chan Batch { return g.out }

// Add stores one item. It blocks when the output channel is full.
func (g *Grouper) Add(ctx context.Context, item Item) error {
	g.mu.Lock()
	b := g.tenants[item.Account]
	if b == nil {
		b = &buf{since: time.Now()}
		g.tenants[item.Account] = b
	}
	b.items = append(b.items, item)
	b.bytes += len(item.Body) + 1
	ready := b.ready(g.maxRecords, g.maxBytes)
	var batch Batch
	if ready {
		batch = b.take()
		delete(g.tenants, item.Account)
	}
	g.mu.Unlock()
	if ready {
		return g.send(ctx, batch)
	}
	return nil
}

// Flush emits everything currently buffered.
func (g *Grouper) Flush(ctx context.Context) error {
	g.mu.Lock()
	batches := g.takeAll()
	g.mu.Unlock()
	for _, batch := range batches {
		if err := g.send(ctx, batch); err != nil {
			return err
		}
	}
	return nil
}

// Loop flushes idle tenants until ctx is done, then flushes the rest and closes Out.
func (g *Grouper) Loop(ctx context.Context) {
	tick := time.NewTicker(g.flushEvery / 4)
	if g.flushEvery < 40*time.Millisecond {
		tick.Reset(g.flushEvery)
	}
	defer tick.Stop()
	defer close(g.out)
	for {
		select {
		case <-ctx.Done():
			_ = g.Flush(context.Background())
			return
		case <-tick.C:
			g.flushDue(ctx)
		}
	}
}

func (g *Grouper) flushDue(ctx context.Context) {
	now := time.Now()
	g.mu.Lock()
	var due []Batch
	for id, b := range g.tenants {
		if b.since.Add(g.flushEvery).After(now) {
			continue
		}
		due = append(due, b.take())
		delete(g.tenants, id)
	}
	g.mu.Unlock()
	for _, batch := range due {
		if g.send(ctx, batch) != nil {
			return
		}
	}
}

func (g *Grouper) takeAll() []Batch {
	var out []Batch
	for id, b := range g.tenants {
		out = append(out, b.take())
		delete(g.tenants, id)
	}
	return out
}

func (b *buf) ready(maxRecords, maxBytes int) bool {
	return len(b.items) >= maxRecords || b.bytes >= maxBytes
}

func (b *buf) take() Batch {
	batch := Batch{Account: b.items[0].Account}
	for _, it := range b.items {
		batch.Bodies = append(batch.Bodies, it.Body)
		batch.Seg = append(batch.Seg, it.Seg)
		batch.Off = append(batch.Off, it.Off)
		batch.Frame = append(batch.Frame, it.Frame)
		batch.Bytes += len(it.Body) + 1
	}
	b.items = nil
	b.bytes = 0
	return batch
}

func (g *Grouper) send(ctx context.Context, batch Batch) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case g.out <- batch:
		return nil
	}
}
