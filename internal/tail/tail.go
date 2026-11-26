// Package tail follows one append-only log file.
//
// The follower polls. The same loop runs on FreeBSD and Linux. A line is
// handed to the caller only when it ends in a newline. The caller must return
// nil only after that line is durable. The saved position is the offset after
// the line.
package tail

import (
	"bufio"
	"context"
	"errors"
	"io"
	"os"
	"syscall"
	"time"
)

// Position is a point in a specific file.
type Position struct {
	Dev    uint64
	Ino    uint64
	Offset int64
}

// Store remembers how far the file has been accepted.
type Store interface {
	Load() (Position, bool, error)
	Save(Position) error
}

// Handler accepts one complete line, without the newline. Reject is an
// incomplete line left behind when the file is replaced.
type Handler interface {
	Accept(line []byte, pos Position) error
	Reject(line []byte, pos Position) error
}

// Follow reads path until ctx is cancelled.
type Follow struct {
	Path    string
	StartAt string
	// A line longer than MaxLine is skipped up to its newline, not handed to Handler.
	MaxLine int
	Poll    time.Duration
	Store   Store
	Handler Handler
	// OnSkip, if set, is told the size of each line skipped for being too long.
	OnSkip func(bytes int64)
}

// Run blocks until ctx is done or a line cannot be made durable.
func (f *Follow) Run(ctx context.Context) error {
	if f.Poll <= 0 {
		f.Poll = 200 * time.Millisecond
	}
	pos, ok, err := f.Store.Load()
	if err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := f.followOne(ctx, &pos, ok)
		ok = true
		if err == nil || errors.Is(err, context.Canceled) {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			continue
		}
		if errors.Is(err, os.ErrNotExist) {
			if sleep(ctx, f.Poll) != nil {
				return ctx.Err()
			}
			continue
		}
		return err
	}
}

func (f *Follow) followOne(ctx context.Context, pos *Position, have bool) error {
	file, err := os.Open(f.Path)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	dev, ino := ident(info)
	offset := int64(0)
	switch {
	case have && pos.Dev == dev && pos.Ino == ino:
		offset = pos.Offset
		if offset > info.Size() {
			offset = 0
		}
	case !have && f.StartAt == "end":
		offset = info.Size()
		*pos = Position{Dev: dev, Ino: ino, Offset: offset}
		if err := f.Store.Save(*pos); err != nil {
			return err
		}
	}
	if _, err := file.Seek(offset, io.SeekStart); err != nil {
		return err
	}
	reader := bufio.NewReaderSize(file, 64<<10)
	var pending []byte
	// Bytes of an oversized line dropped so far. While it is above zero, the rest of that
	// line is read and dropped too, and the position moves past it at its newline.
	var skipped int64
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		part, err := reader.ReadSlice('\n')
		if skipped == 0 && len(pending)+len(part) > f.MaxLine {
			skipped = int64(len(pending))
			pending = nil
		}
		if skipped > 0 {
			skipped += int64(len(part))
			if err == nil {
				offset += skipped
				*pos = Position{Dev: dev, Ino: ino, Offset: offset}
				if f.OnSkip != nil {
					f.OnSkip(skipped)
				}
				skipped = 0
				continue
			}
			if errors.Is(err, bufio.ErrBufferFull) {
				continue
			}
			if !errors.Is(err, io.EOF) {
				return err
			}
			// The long line isn't finished yet. Wait for the rest, or for the file to change.
			action, err := f.afterEOF(ctx, dev, ino, offset, int(skipped))
			if err != nil {
				return err
			}
			switch action {
			case actionReopen:
				offset += skipped
				*pos = Position{Dev: dev, Ino: ino, Offset: offset}
				return nil
			case actionTruncate:
				if _, err := file.Seek(0, io.SeekStart); err != nil {
					return err
				}
				reader = bufio.NewReaderSize(file, 64<<10)
				skipped = 0
				offset = 0
			}
			continue
		}
		pending = append(pending, part...)
		if err == nil {
			body := pending[:len(pending)-1]
			next := offset + int64(len(pending))
			nextPos := Position{Dev: dev, Ino: ino, Offset: next}
			if aerr := f.Handler.Accept(body, nextPos); aerr != nil {
				return aerr
			}
			offset = next
			*pos = nextPos
			pending = nil
			continue
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		action, err := f.afterEOF(ctx, dev, ino, offset, len(pending))
		if err != nil {
			return err
		}
		switch action {
		case actionReopen:
			if len(pending) > 0 {
				next := offset + int64(len(pending))
				nextPos := Position{Dev: dev, Ino: ino, Offset: next}
				if aerr := f.Handler.Reject(pending, nextPos); aerr != nil {
					return aerr
				}
				*pos = nextPos
			}
			return nil
		case actionTruncate:
			if _, err := file.Seek(0, io.SeekStart); err != nil {
				return err
			}
			reader = bufio.NewReaderSize(file, 64<<10)
			pending = nil
			offset = 0
		}
	}
}

type action int

const (
	actionWait action = iota
	actionReopen
	actionTruncate
)

func (f *Follow) afterEOF(ctx context.Context, dev, ino uint64, offset int64, pending int) (action, error) {
	if err := sleep(ctx, f.Poll); err != nil {
		return 0, err
	}
	cur, err := os.Stat(f.Path)
	if err != nil {
		if os.IsNotExist(err) {
			return actionReopen, nil
		}
		return 0, err
	}
	nd, ni := ident(cur)
	if nd != dev || ni != ino {
		return actionReopen, nil
	}
	if cur.Size() < offset+int64(pending) {
		return actionTruncate, nil
	}
	return actionWait, nil
}

func ident(info os.FileInfo) (uint64, uint64) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, 0
	}
	return uint64(st.Dev), uint64(st.Ino)
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
