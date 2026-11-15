package wal

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestSmallQueueRecoversAfterDelivery(t *testing.T) {
	dir := t.TempDir()
	log, err := Open(dir, 8192)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	first, err := log.Append(0, bytes.Repeat([]byte("a"), 4096))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = log.Append(0, bytes.Repeat([]byte("b"), 4096)); !errors.Is(err, ErrFull) {
		t.Fatal("full queue accepted record", err)
	}
	if err = log.MarkDelivered(first.Pos, first.Frame); err != nil {
		t.Fatal(err)
	}
	if _, err = log.Append(0, bytes.Repeat([]byte("b"), 4096)); err != nil {
		t.Fatal("delivered queue did not recover", err)
	}
	if err = log.Sync(); err != nil {
		t.Fatal(err)
	}
	rows, err := log.Replay()
	if err != nil || len(rows) != 1 || rows[0].Body[0] != 'b' {
		t.Fatal("queue lost pending record", err)
	}
}

func TestAppendReplayAck(t *testing.T) {
	dir := t.TempDir()
	log, err := Open(dir, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	first, err := log.Append(2, []byte(`{"logs_account_id":"2"}`))
	if err != nil {
		t.Fatal(err)
	}
	second, err := log.Append(7, []byte(`{"logs_account_id":"7"}`))
	if err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	log, err = Open(dir, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	got, err := log.Replay()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Account != 2 || got[1].Account != 7 {
		t.Fatalf("%+v", got)
	}
	if err := log.MarkDelivered(first.Pos, first.Frame); err != nil {
		t.Fatal(err)
	}
	got, err = log.Replay()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Account != 7 || got[0].Pos != second.Pos {
		t.Fatalf("after ack %+v", got)
	}
}

func TestTornTail(t *testing.T) {
	dir := t.TempDir()
	log, err := Open(dir, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := log.Append(1, []byte(`{"ok":true}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := log.active.file.WriteAt([]byte("torn"), log.active.size); err != nil {
		t.Fatal(err)
	}
	log.active.size += 4
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	log, err = Open(dir, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	got, err := log.Replay()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Account != 1 {
		t.Fatalf("%+v", got)
	}
}

func TestCorruptChecksum(t *testing.T) {
	dir := t.TempDir()
	log, err := Open(dir, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	rec, err := log.Append(1, []byte(`{"ok":true}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := log.active.file.WriteAt([]byte{0xff}, rec.Pos.Off+headerSize); err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, 1<<20); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err %v", err)
	}
}

func TestDiskFull(t *testing.T) {
	dir := t.TempDir()
	log, err := Open(dir, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	log.max = 40
	if _, err := log.Append(1, []byte(`{"logs_account_id":"1","pad":"this line is definitely over the tiny limit"}`)); !errors.Is(err, ErrFull) {
		t.Fatalf("err %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "ack.json")); err == nil {
		t.Fatal("ack file should not be required yet")
	}
}
