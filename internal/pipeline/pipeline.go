// Package pipeline connects the tail, the local queue, and VictoriaLogs.
package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"angelcloud/kproxy-logs-ingest/internal/batch"
	"angelcloud/kproxy-logs-ingest/internal/config"
	"angelcloud/kproxy-logs-ingest/internal/deliver"
	"angelcloud/kproxy-logs-ingest/internal/metrics"
	"angelcloud/kproxy-logs-ingest/internal/parse"
	"angelcloud/kproxy-logs-ingest/internal/tail"
	"angelcloud/kproxy-logs-ingest/internal/wal"
)

// commitEvery and commitRecords bound how long and how many records wait for a group commit.
// The queue syncs a group at once. A record is only delivered, and the checkpoint only moves
// past it, once it's durable. A crash re-reads the uncommitted lines from the source.
const (
	commitEvery   = 200 * time.Millisecond
	commitRecords = 1000
)

// Pipeline is the running collector.
type Pipeline struct {
	cfg config.Config
	log *slog.Logger
	// Lines skipped for being too long since the last warning about them.
	skippedLines  int
	skippedLogged time.Time
	stats         *metrics.Stats
	queue         *wal.Log
	client        *deliver.Client
	group         *batch.Grouper
	store         *fileStore
	quarant       *os.File
	ctx           context.Context

	commitMu  sync.Mutex
	uncommit  []wal.Record
	commitPos tail.Position
	dirty     bool
}

// New opens the queue and the VictoriaLogs client.
func New(cfg config.Config, logger *slog.Logger) (*Pipeline, error) {
	if err := os.MkdirAll(cfg.Storage.Path, 0o700); err != nil {
		return nil, err
	}
	queue, err := wal.Open(filepath.Join(cfg.Storage.Path, "queue"), int64(cfg.Storage.MaxSize))
	if err != nil {
		return nil, err
	}
	client, err := deliver.New(deliver.Options{
		URL:          cfg.VictoriaLogs.URL,
		ProjectID:    cfg.VictoriaLogs.ProjectID,
		Timeout:      cfg.VictoriaLogs.Timeout,
		Gzip:         cfg.VictoriaLogs.Compression == "gzip",
		MsgField:     cfg.VictoriaLogs.MsgField,
		StreamFields: cfg.VictoriaLogs.StreamFields,
		AuthHeaders:  cfg.VictoriaLogs.AuthHeaders,
		CAFile:       cfg.VictoriaLogs.CAFile,
	})
	if err != nil {
		queue.Close()
		return nil, err
	}
	q, err := os.OpenFile(filepath.Join(cfg.Storage.Path, "quarantine.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		queue.Close()
		return nil, err
	}
	p := &Pipeline{
		cfg:     cfg,
		log:     logger,
		stats:   &metrics.Stats{},
		queue:   queue,
		client:  client,
		group:   batch.New(cfg.Batch.MaxRecords, int(cfg.Batch.MaxBytes), cfg.Batch.FlushInterval, cfg.Batch.Workers),
		store:   &fileStore{path: filepath.Join(cfg.Storage.Path, "checkpoint.json")},
		quarant: q,
	}
	p.client.OnRetry = func() { p.stats.Retries.Add(1) }
	return p, nil
}

// Stats returns the counters.
func (p *Pipeline) Stats() *metrics.Stats { return p.stats }

// Run tails the log until ctx is cancelled, then drains for the shutdown timeout.
func (p *Pipeline) Run(ctx context.Context) error {
	p.ctx = ctx
	defer p.queue.Close()
	defer p.quarant.Close()
	if p.cfg.Metrics.Listen != "" {
		srv := &http.Server{Addr: p.cfg.Metrics.Listen, Handler: http.HandlerFunc(p.stats.Serve)}
		go func() {
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				p.log.Error("metrics", "err", err)
			}
		}()
		defer srv.Close()
	}
	work, stopWork := context.WithCancel(context.Background())
	defer stopWork()
	go func() {
		<-ctx.Done()
		timer := time.NewTimer(p.cfg.Storage.ShutdownTimeout)
		defer timer.Stop()
		select {
		case <-work.Done():
		case <-timer.C:
			stopWork()
		}
	}()

	var wg sync.WaitGroup
	for i := 0; i < p.cfg.Batch.Workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for job := range p.group.Out() {
				p.deliver(work, job)
			}
		}()
	}
	// The grouper outlives ctx so the last commit below can still hand it records.
	groupCtx, stopGroup := context.WithCancel(context.Background())
	defer stopGroup()
	go p.group.Loop(groupCtx)

	replay, err := p.queue.Replay()
	if err != nil {
		return err
	}
	p.log.Info("replay", "records", len(replay))
	for _, rec := range replay {
		if err := p.enqueue(ctx, rec); err != nil {
			return err
		}
	}

	follower := tail.Follow{
		Path:    p.cfg.Source.Path,
		StartAt: p.cfg.Source.StartAt,
		MaxLine: int(p.cfg.Source.MaxLineSize),
		Poll:    p.cfg.Source.PollInterval,
		Store:   p.store,
		Handler: p,
		OnSkip:  p.skippedLine,
	}
	committerDone := make(chan struct{})
	committer, stopCommitter := context.WithCancel(context.Background())
	defer stopCommitter()
	go func() {
		defer close(committerDone)
		tick := time.NewTicker(commitEvery)
		defer tick.Stop()
		for {
			select {
			case <-committer.Done():
				return
			case <-tick.C:
				if err := p.commit(); err != nil {
					p.log.Error("commit", "err", err.Error())
				}
			}
		}
	}()
	err = follower.Run(ctx)
	stopCommitter()
	<-committerDone
	if cerr := p.commit(); cerr != nil {
		p.log.Error("commit", "err", cerr.Error())
	}
	stopGroup()
	wg.Wait()
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

// Accept persists one complete source line, then queues it for delivery.
func (p *Pipeline) Accept(line []byte, pos tail.Position) error {
	for {
		err := p.acceptOnce(line, pos)
		if !errors.Is(err, wal.ErrFull) {
			return err
		}
		// Delivery can only make room for what has been committed.
		if err := p.commit(); err != nil {
			return err
		}
		p.log.Warn("local queue is full, waiting")
		timer := time.NewTimer(p.cfg.Source.PollInterval)
		select {
		case <-p.ctx.Done():
			timer.Stop()
			return p.ctx.Err()
		case <-timer.C:
		}
	}
}

func (p *Pipeline) acceptOnce(line []byte, pos tail.Position) error {
	rec, err := parse.Prepare(line)
	if err != nil {
		p.stats.Invalid.Add(1)
		p.log.Warn("invalid record", "reason", err.Error())
		if err := p.quarantine(err.Error(), line); err != nil {
			return err
		}
		p.commitMu.Lock()
		p.commitPos, p.dirty = pos, true
		p.commitMu.Unlock()
		return nil
	}
	stored, err := p.queue.Append(rec.Account, rec.Body)
	if err != nil {
		return err
	}
	p.stats.Read.Add(1)
	p.stats.Offset.Store(pos.Offset)
	p.stats.Buffered.Add(1)
	p.stats.BufferedB.Store(p.queue.Used())
	p.commitMu.Lock()
	p.uncommit = append(p.uncommit, stored)
	p.commitPos, p.dirty = pos, true
	full := len(p.uncommit) >= commitRecords
	p.commitMu.Unlock()
	if full {
		return p.commit()
	}
	return nil
}

// commit makes what has been accepted durable, moves the checkpoint, and queues it for delivery.
func (p *Pipeline) commit() error {
	p.commitMu.Lock()
	defer p.commitMu.Unlock()
	if !p.dirty {
		return nil
	}
	if err := p.queue.Sync(); err != nil {
		return err
	}
	if err := p.store.Save(p.commitPos); err != nil {
		return err
	}
	p.dirty = false
	records := p.uncommit
	p.uncommit = nil
	for _, rec := range records {
		if err := p.enqueue(context.Background(), rec); err != nil {
			return err
		}
	}
	return nil
}

// Reject quarantines a partial line left at rotation.
func (p *Pipeline) Reject(line []byte, pos tail.Position) error {
	p.stats.Invalid.Add(1)
	p.log.Warn("incomplete line at rotation")
	if err := p.quarantine("incomplete line", line); err != nil {
		return err
	}
	p.commitMu.Lock()
	p.commitPos, p.dirty = pos, true
	p.commitMu.Unlock()
	return p.commit()
}

func (p *Pipeline) enqueue(ctx context.Context, rec wal.Record) error {
	return p.group.Add(ctx, batch.Item{
		Account: rec.Account,
		Body:    rec.Body,
		Seg:     rec.Pos.Seg,
		Off:     rec.Pos.Off,
		Frame:   rec.Frame,
	})
}

func (p *Pipeline) deliver(ctx context.Context, job batch.Batch) {
	start := time.Now()
	err := p.client.Send(ctx, job.Account, job.Bodies)
	if err == nil {
		p.ack(job)
		p.stats.Observe(time.Since(start), len(job.Bodies))
		p.stats.Buffered.Add(-int64(len(job.Bodies)))
		p.stats.BufferedB.Store(p.queue.Used())
		return
	}
	p.stats.HTTPFailed.Add(1)
	if errors.Is(err, deliver.ErrRejected) {
		p.log.Error("batch rejected", "account", job.Account, "records", len(job.Bodies), "err", err.Error())
		for _, body := range job.Bodies {
			if qerr := p.quarantine("rejected by victorialogs", body); qerr != nil {
				p.log.Error("quarantine", "err", qerr.Error())
				return
			}
		}
		p.ack(job)
		p.stats.Invalid.Add(int64(len(job.Bodies)))
		return
	}
	p.log.Warn("batch not acknowledged", "account", job.Account, "err", err.Error())
}

func (p *Pipeline) ack(job batch.Batch) {
	positions := make([]wal.Pos, len(job.Bodies))
	for i := range job.Bodies {
		positions[i] = wal.Pos{Seg: job.Seg[i], Off: job.Off[i]}
	}
	if err := p.queue.MarkDeliveredBatch(positions, job.Frame); err != nil {
		p.log.Error("ack", "err", err.Error())
	}
}

func (p *Pipeline) quarantine(reason string, line []byte) error {
	info, err := p.quarant.Stat()
	if err != nil {
		return err
	}
	if info.Size() > int64(p.cfg.Storage.QuarantineMax) {
		return fmt.Errorf("quarantine file is full")
	}
	rec, err := json.Marshal(struct {
		Reason string `json:"reason"`
		Line   string `json:"line"`
	}{Reason: reason, Line: string(line)})
	if err != nil {
		return err
	}
	rec = append(rec, '\n')
	if _, err := p.quarant.Write(rec); err != nil {
		return err
	}
	return p.quarant.Sync()
}

type fileStore struct {
	path string
	mu   sync.Mutex
}

func (s *fileStore) Load() (tail.Position, bool, error) {
	b, err := os.ReadFile(s.path)
	if os.IsNotExist(err) {
		return tail.Position{}, false, nil
	}
	if err != nil {
		return tail.Position{}, false, err
	}
	var pos tail.Position
	if err := json.Unmarshal(b, &pos); err != nil {
		return tail.Position{}, false, err
	}
	return pos, true, nil
}

func (s *fileStore) Save(pos tail.Position) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := json.Marshal(pos)
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	if err := syncFile(tmp); err != nil {
		return err
	}
	if err := os.Rename(tmp, s.path); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(s.path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func syncFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

// skippedLine logs lines skipped for being longer than max_line_size, at most once a
// minute, so a flood of them can't flood the collector's own log. Only the follower calls it.
func (p *Pipeline) skippedLine(bytes int64) {
	p.skippedLines++
	if time.Since(p.skippedLogged) < time.Minute {
		return
	}
	p.log.Warn("skipped log lines longer than max_line_size", "lines", p.skippedLines, "last_bytes", bytes)
	p.skippedLines = 0
	p.skippedLogged = time.Now()
}
