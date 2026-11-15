// Package config loads the collector's YAML file.
package config

import (
	"angelcloud/kproxy-logs-ingest/internal/activity"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Config is the collector's settings. Zero values are replaced by defaults
// after the file is decoded, then the result is validated.
type Config struct {
	Activity     activity.Config `yaml:"activity"`
	Source       Source          `yaml:"source"`
	VictoriaLogs VictoriaLogs    `yaml:"victorialogs"`
	Batch        Batch           `yaml:"batch"`
	Storage      Storage         `yaml:"storage"`
	Logging      Logging         `yaml:"logging"`
	Metrics      Metrics         `yaml:"metrics"`
}

// Source is the kproxy access log to follow.
type Source struct {
	Path         string        `yaml:"path"`
	StartAt      string        `yaml:"start_at"`
	MaxLineSize  ByteSize      `yaml:"max_line_size"`
	PollInterval time.Duration `yaml:"poll_interval"`
}

// VictoriaLogs is the ingestion endpoint. AccountID comes from each record.
// ProjectID is this value for every tenant.
type VictoriaLogs struct {
	URL          string            `yaml:"url"`
	ProjectID    uint32            `yaml:"project_id"`
	Timeout      time.Duration     `yaml:"timeout"`
	Compression  string            `yaml:"compression"`
	StreamFields []string          `yaml:"stream_fields"`
	MsgField     string            `yaml:"msg_field"`
	AuthHeaders  map[string]string `yaml:"auth_headers"`
	CAFile       string            `yaml:"ca_file"`
}

// Batch is how records are grouped before an HTTP request.
type Batch struct {
	MaxRecords    int           `yaml:"max_records"`
	MaxBytes      ByteSize      `yaml:"max_bytes"`
	FlushInterval time.Duration `yaml:"flush_interval"`
	Workers       int           `yaml:"workers"`
}

// Storage is the local queue and checkpoint directory.
type Storage struct {
	Path            string        `yaml:"path"`
	MaxSize         ByteSize      `yaml:"max_size"`
	QuarantineMax   ByteSize      `yaml:"quarantine_max"`
	ShutdownTimeout time.Duration `yaml:"shutdown_timeout"`
}

// Logging is the collector's own log, not the access log.
type Logging struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

// Metrics is an optional local text endpoint. Empty Listen leaves it off.
type Metrics struct {
	Listen string `yaml:"listen"`
}

// ByteSize is a count of bytes. YAML accepts a plain integer or a string
// such as 256KiB, 1MiB, or 1GiB (1024-based).
type ByteSize int64

// UnmarshalYAML accepts an integer or a unit string.
func (b *ByteSize) UnmarshalYAML(value *yaml.Node) error {
	var n int64
	if err := value.Decode(&n); err == nil {
		if n < 0 {
			return fmt.Errorf("size must be >= 0")
		}
		*b = ByteSize(n)
		return nil
	}
	var s string
	if err := value.Decode(&s); err != nil {
		return fmt.Errorf("size must be an integer or a string such as 1MiB")
	}
	parsed, err := ParseByteSize(s)
	if err != nil {
		return err
	}
	*b = ByteSize(parsed)
	return nil
}

// ParseByteSize parses a 1024-based size. An empty string is zero.
func ParseByteSize(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, nil
	}
	units := []struct {
		suffix string
		mult   int64
	}{
		{"GiB", 1 << 30},
		{"MiB", 1 << 20},
		{"KiB", 1 << 10},
		{"GB", 1000 * 1000 * 1000},
		{"MB", 1000 * 1000},
		{"KB", 1000},
		{"B", 1},
	}
	for _, u := range units {
		if strings.HasSuffix(s, u.suffix) {
			num := strings.TrimSpace(strings.TrimSuffix(s, u.suffix))
			var n int64
			if _, err := fmt.Sscan(num, &n); err != nil || n < 0 {
				return 0, fmt.Errorf("invalid size %q", s)
			}
			return n * u.mult, nil
		}
	}
	var n int64
	if _, err := fmt.Sscan(s, &n); err != nil || n < 0 {
		return 0, fmt.Errorf("invalid size %q", s)
	}
	return n, nil
}

// Load reads path and returns a validated config with defaults filled in.
func Load(path string) (Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return Config{}, fmt.Errorf("open config %s: %w", path, err)
	}
	defer f.Close()
	return decode(f, path)
}

func decode(r io.Reader, name string) (Config, error) {
	dec := yaml.NewDecoder(r)
	dec.KnownFields(true)
	var cfg Config
	if err := dec.Decode(&cfg); err != nil {
		return Config{}, fmt.Errorf("parse config %s: %w", name, err)
	}
	cfg.applyDefaults()
	if err := cfg.validate(); err != nil {
		return Config{}, fmt.Errorf("config %s: %w", name, err)
	}
	return cfg, nil
}

func (c *Config) applyDefaults() {
	if c.Source.StartAt == "" {
		c.Source.StartAt = "end"
	}
	if c.Source.MaxLineSize == 0 {
		c.Source.MaxLineSize = 1 << 20
	}
	if c.Source.PollInterval == 0 {
		c.Source.PollInterval = 200 * time.Millisecond
	}
	if c.VictoriaLogs.Timeout == 0 {
		c.VictoriaLogs.Timeout = 10 * time.Second
	}
	if c.VictoriaLogs.Compression == "" {
		c.VictoriaLogs.Compression = "gzip"
	}
	if c.VictoriaLogs.MsgField == "" {
		c.VictoriaLogs.MsgField = "msg"
	}
	if len(c.VictoriaLogs.StreamFields) == 0 {
		c.VictoriaLogs.StreamFields = []string{"service_name", "service_id", "namespace_id", "source"}
	}
	if c.Batch.MaxRecords == 0 {
		c.Batch.MaxRecords = 500
	}
	if c.Batch.MaxBytes == 0 {
		c.Batch.MaxBytes = 256 << 10
	}
	if c.Batch.FlushInterval == 0 {
		c.Batch.FlushInterval = 2 * time.Second
	}
	if c.Batch.Workers == 0 {
		c.Batch.Workers = 4
	}
	if c.Storage.MaxSize == 0 {
		c.Storage.MaxSize = 1 << 30
	}
	if c.Storage.QuarantineMax == 0 {
		c.Storage.QuarantineMax = 64 << 20
	}
	if c.Storage.ShutdownTimeout == 0 {
		c.Storage.ShutdownTimeout = 10 * time.Second
	}
	if c.Logging.Level == "" {
		c.Logging.Level = "info"
	}
	if c.Logging.Format == "" {
		c.Logging.Format = "json"
	}
}

func (c Config) validate() error {
	if c.Source.Path == "" {
		return fmt.Errorf("source.path is required")
	}
	switch c.Source.StartAt {
	case "end", "beginning":
	default:
		return fmt.Errorf("source.start_at must be end or beginning, got %q", c.Source.StartAt)
	}
	if c.Source.MaxLineSize < 1024 {
		return fmt.Errorf("source.max_line_size must be at least 1024 bytes")
	}
	if c.Source.PollInterval < 10*time.Millisecond {
		return fmt.Errorf("source.poll_interval must be at least 10ms")
	}
	if c.VictoriaLogs.URL == "" {
		return fmt.Errorf("victorialogs.url is required")
	}
	if !strings.HasPrefix(c.VictoriaLogs.URL, "http://") && !strings.HasPrefix(c.VictoriaLogs.URL, "https://") {
		return fmt.Errorf("victorialogs.url must start with http:// or https://")
	}
	if strings.Contains(c.VictoriaLogs.URL, "@") {
		return fmt.Errorf("victorialogs.url must not contain credentials. Use auth_headers")
	}
	switch c.VictoriaLogs.Compression {
	case "gzip", "none":
	default:
		return fmt.Errorf("victorialogs.compression must be gzip or none")
	}
	if len(c.VictoriaLogs.StreamFields) == 0 {
		return fmt.Errorf("victorialogs.stream_fields must name at least one field")
	}
	if c.VictoriaLogs.MsgField == "" {
		return fmt.Errorf("victorialogs.msg_field is required")
	}
	if c.VictoriaLogs.Timeout <= 0 {
		return fmt.Errorf("victorialogs.timeout must be > 0")
	}
	if c.Batch.MaxRecords < 1 {
		return fmt.Errorf("batch.max_records must be >= 1")
	}
	if c.Batch.MaxBytes < 1 {
		return fmt.Errorf("batch.max_bytes must be >= 1")
	}
	if c.Batch.FlushInterval <= 0 {
		return fmt.Errorf("batch.flush_interval must be > 0")
	}
	if c.Batch.Workers < 1 || c.Batch.Workers > 64 {
		return fmt.Errorf("batch.workers must be from 1 to 64")
	}
	if c.Storage.Path == "" {
		return fmt.Errorf("storage.path is required")
	}
	if c.Storage.MaxSize < 1<<20 {
		return fmt.Errorf("storage.max_size must be at least 1MiB")
	}
	switch c.Logging.Level {
	case "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("logging.level must be debug, info, warn, or error")
	}
	switch c.Logging.Format {
	case "json", "text":
	default:
		return fmt.Errorf("logging.format must be json or text")
	}
	return nil
}
