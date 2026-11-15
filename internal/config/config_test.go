package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLoadDefaultsAndRejectUnknown(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "kproxy-logs-ingest.yaml")
	body := []byte("source:\n  path: /tmp/kproxy-access.log\nvictorialogs:\n  url: http://127.0.0.1:9428\nstorage:\n  path: " + filepath.Join(dir, "data") + "\n")
	if err := os.WriteFile(path, body, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Source.StartAt != "end" || cfg.Batch.MaxRecords != 500 || cfg.Batch.Workers != 4 {
		t.Fatalf("defaults: %+v", cfg)
	}
	if cfg.Source.MaxLineSize != 1<<20 || cfg.VictoriaLogs.Compression != "gzip" {
		t.Fatalf("sizes: %+v", cfg.Source)
	}
	bad := filepath.Join(dir, "bad.yaml")
	if err := os.WriteFile(bad, []byte("source:\n  path: /tmp/x\n  nope: 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(bad); err == nil {
		t.Fatal("accepted unknown field")
	}
}

func TestByteSize(t *testing.T) {
	n, err := ParseByteSize("256KiB")
	if err != nil || n != 256<<10 {
		t.Fatal(n, err)
	}
	n, err = ParseByteSize("1GiB")
	if err != nil || n != 1<<30 {
		t.Fatal(n, err)
	}
	if _, err := ParseByteSize("-1"); err == nil {
		t.Fatal("accepted negative")
	}
	_ = time.Second
}
