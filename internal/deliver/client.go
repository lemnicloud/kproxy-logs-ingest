// Package deliver sends one tenant's batch to VictoriaLogs.
package deliver

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// ErrRejected is a 4xx VictoriaLogs refused and that will not succeed on retry,
// other than 408 and 429.
var ErrRejected = errors.New("victorialogs rejected the batch")

// Client is a shared HTTP client for /insert/jsonline.
type Client struct {
	base         *url.URL
	project      uint32
	timeout      time.Duration
	gzip         bool
	msgField     string
	streamFields string
	auth         map[string]string
	http         *http.Client
	rng          *rand.Rand
	// OnRetry is called before each attempt after the first.
	OnRetry func()
}

// Options configures the client.
type Options struct {
	URL          string
	ProjectID    uint32
	Timeout      time.Duration
	Gzip         bool
	MsgField     string
	StreamFields []string
	AuthHeaders  map[string]string
	CAFile       string
}

// New builds a client. The URL is the VictoriaLogs origin, without a path.
func New(opt Options) (*Client, error) {
	u, err := url.Parse(strings.TrimRight(opt.URL, "/"))
	if err != nil {
		return nil, err
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("victorialogs url scheme")
	}
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if opt.CAFile != "" {
		pem, err := os.ReadFile(opt.CAFile)
		if err != nil {
			return nil, fmt.Errorf("read ca file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("ca file has no certificates")
		}
		tlsCfg.RootCAs = pool
	}
	transport := &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		MaxIdleConns:        32,
		MaxIdleConnsPerHost: 8,
		IdleConnTimeout:     90 * time.Second,
		TLSHandshakeTimeout: 5 * time.Second,
		TLSClientConfig:     tlsCfg,
		DisableCompression:  true,
	}
	timeout := opt.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	return &Client{
		base:         u,
		project:      opt.ProjectID,
		timeout:      timeout,
		gzip:         opt.Gzip,
		msgField:     opt.MsgField,
		streamFields: strings.Join(opt.StreamFields, ","),
		auth:         opt.AuthHeaders,
		http:         &http.Client{Transport: transport},
		rng:          rand.New(rand.NewSource(time.Now().UnixNano())),
	}, nil
}

// Send posts body, which is newline-delimited JSON without a required trailing
// newline on the last record. It retries network errors, 429, and 5xx until
// ctx is cancelled. A timeout after the server has accepted the body can
// duplicate records on the retry. That is at-least-once delivery.
func (c *Client) Send(ctx context.Context, account uint32, records [][]byte) error {
	var wait time.Duration
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			if err := sleep(ctx, wait); err != nil {
				return err
			}
		}
		err := c.post(ctx, account, records)
		if err == nil {
			return nil
		}
		if errors.Is(err, ErrRejected) {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if c.OnRetry != nil {
			c.OnRetry()
		}
		wait = backoff(c.rng, attempt)
	}
}

func (c *Client) post(ctx context.Context, account uint32, records [][]byte) error {
	var raw bytes.Buffer
	for i, rec := range records {
		raw.Write(rec)
		if i < len(records)-1 || !bytes.HasSuffix(rec, []byte("\n")) {
			raw.WriteByte('\n')
		}
	}
	payload := raw.Bytes()
	var body io.Reader
	encoding := ""
	if c.gzip {
		var zipped bytes.Buffer
		w := gzip.NewWriter(&zipped)
		if _, err := w.Write(payload); err != nil {
			return err
		}
		if err := w.Close(); err != nil {
			return err
		}
		body = &zipped
		encoding = "gzip"
	} else {
		body = bytes.NewReader(payload)
	}
	endpoint := *c.base
	endpoint.Path = strings.TrimRight(c.base.Path, "/") + "/insert/jsonline"
	q := endpoint.Query()
	q.Set("_time_field", "_time")
	q.Set("_msg_field", c.msgField)
	q.Set("_stream_fields", c.streamFields)
	endpoint.RawQuery = q.Encode()
	reqCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint.String(), body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/stream+json")
	req.Header.Set("AccountID", strconv.FormatUint(uint64(account), 10))
	req.Header.Set("ProjectID", strconv.FormatUint(uint64(c.project), 10))
	if encoding != "" {
		req.Header.Set("Content-Encoding", encoding)
	}
	for k, v := range c.auth {
		req.Header.Set(k, v)
	}
	res, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, res.Body)
	if res.StatusCode >= 200 && res.StatusCode < 300 {
		return nil
	}
	if res.StatusCode == http.StatusRequestTimeout || res.StatusCode == http.StatusTooManyRequests || res.StatusCode >= 500 {
		return fmt.Errorf("victorialogs status %d", res.StatusCode)
	}
	if res.StatusCode >= 400 && res.StatusCode < 500 {
		return fmt.Errorf("%w: status %d", ErrRejected, res.StatusCode)
	}
	return fmt.Errorf("victorialogs status %d", res.StatusCode)
}

func backoff(rng *rand.Rand, attempt int) time.Duration {
	if attempt > 6 {
		attempt = 6
	}
	base := 200 * time.Millisecond * time.Duration(1<<attempt)
	if base > 30*time.Second {
		base = 30 * time.Second
	}
	jitter := time.Duration(rng.Int63n(int64(base/2 + 1)))
	return base/2 + jitter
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
