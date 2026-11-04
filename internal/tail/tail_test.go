package tail

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type memStore struct {
	mu  sync.Mutex
	pos Position
	ok  bool
}

func (m *memStore) Load() (Position, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.pos, m.ok, nil
}

func (m *memStore) Save(pos Position) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pos = pos
	m.ok = true
	return nil
}

type collect struct {
	mu     sync.Mutex
	lines  []string
	reject []string
	store  *memStore
}

func (c *collect) Accept(line []byte, pos Position) error {
	c.mu.Lock()
	c.lines = append(c.lines, string(line))
	c.mu.Unlock()
	if c.store != nil {
		return c.store.Save(pos)
	}
	return nil
}

func (c *collect) Reject(line []byte, _ Position) error {
	c.mu.Lock()
	c.reject = append(c.reject, string(line))
	c.mu.Unlock()
	return nil
}

func (c *collect) snapshot() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := append([]string(nil), c.lines...)
	return out
}

func TestRenameRotationAndRestart(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "access.log")
	if err := os.WriteFile(path, []byte("one\ntwo\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	store := &memStore{}
	got := &collect{store: store}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_ = (&Follow{Path: path, StartAt: "beginning", MaxLine: 1 << 20, Poll: 15 * time.Millisecond, Store: store, Handler: got}).Run(ctx)
	}()
	waitFor(t, func() bool { return len(got.snapshot()) >= 2 })
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("three\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return len(got.snapshot()) >= 3 })
	cancel()
	lines := got.snapshot()
	if lines[0] != "one" || lines[1] != "two" || lines[2] != "three" {
		t.Fatalf("%q", lines)
	}

	got2 := &collect{}
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("four\n"); err != nil {
		t.Fatal(err)
	}
	f.Close()
	go func() {
		_ = (&Follow{Path: path, StartAt: "end", MaxLine: 1 << 20, Poll: 15 * time.Millisecond, Store: store, Handler: got2}).Run(ctx2)
	}()
	waitFor(t, func() bool { return len(got2.snapshot()) >= 1 })
	if got2.snapshot()[0] != "four" {
		t.Fatalf("restart read %q", got2.snapshot())
	}
}

func TestCopyTruncate(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "access.log")
	if err := os.WriteFile(path, []byte("alpha\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	store := &memStore{}
	got := &collect{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_ = (&Follow{Path: path, StartAt: "beginning", MaxLine: 1 << 20, Poll: 15 * time.Millisecond, Store: store, Handler: got}).Run(ctx)
	}()
	waitFor(t, func() bool { return len(got.snapshot()) == 1 })
	if err := os.Truncate(path, 0); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("beta\n"); err != nil {
		t.Fatal(err)
	}
	f.Close()
	waitFor(t, func() bool {
		s := got.snapshot()
		return len(s) >= 2 && s[len(s)-1] == "beta"
	})
}

func TestDisappearAndRecreate(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "access.log")
	if err := os.WriteFile(path, []byte("a\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	store := &memStore{}
	got := &collect{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_ = (&Follow{Path: path, StartAt: "beginning", MaxLine: 1 << 20, Poll: 15 * time.Millisecond, Store: store, Handler: got}).Run(ctx)
	}()
	waitFor(t, func() bool { return len(got.snapshot()) == 1 })
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	time.Sleep(40 * time.Millisecond)
	if err := os.WriteFile(path, []byte("b\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		s := got.snapshot()
		return len(s) >= 2 && s[len(s)-1] == "b"
	})
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("timed out")
}
