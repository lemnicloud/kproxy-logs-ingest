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
	"math/rand/v2"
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
		http: &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}},
	}, nil
}

// Send posts body, which is newline-delimited JSON without a required trailing
// newline on the last record. It retries network errors, 429, and 5xx until
// ctx is cancelled. A timeout after the server has accepted the body can
// duplicate records on the retry. That is at-least-once delivery.
func (c *Client) Send(ctx context.Context, account uint32, records [][]byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	payload, err := c.encode(records)
	if err != nil {
		return err
	}
	var wait time.Duration
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			if err := sleep(ctx, wait); err != nil {
				return err
			}
		}
		err := c.post(ctx, account, payload)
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
		wait = backoff(attempt)
	}
}

// Encode once per batch. Retries get independent readers over the same bytes.
func (c *Client) encode(records [][]byte) ([]byte, error) {
	var buf bytes.Buffer
	var dst io.Writer = &buf
	var zipped *gzip.Writer
	if c.gzip {
		zipped = gzip.NewWriter(&buf)
		dst = zipped
	} else {
		size := 0
		for _, rec := range records {
			size += len(rec) + 1
		}
		buf.Grow(size)
	}
	newline := []byte{'\n'}
	for _, rec := range records {
		if _, err := dst.Write(rec); err != nil {
			return nil, err
		}
		if !bytes.HasSuffix(rec, newline) {
			if _, err := dst.Write(newline); err != nil {
				return nil, err
			}
		}
	}
	if zipped != nil {
		if err := zipped.Close(); err != nil {
			return nil, err
		}
	}
	return buf.Bytes(), nil
}

func (c *Client) post(ctx context.Context, account uint32, payload []byte) error {
	endpoint := *c.base
	endpoint.Path = strings.TrimRight(c.base.Path, "/") + "/insert/jsonline"
	q := endpoint.Query()
	q.Set("_time_field", "_time")
	q.Set("_msg_field", c.msgField)
	q.Set("_stream_fields", c.streamFields)
	endpoint.RawQuery = q.Encode()
	reqCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint.String(), bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/stream+json")
	req.Header.Set("AccountID", strconv.FormatUint(uint64(account), 10))
	req.Header.Set("ProjectID", strconv.FormatUint(uint64(c.project), 10))
	if c.gzip {
		req.Header.Set("Content-Encoding", "gzip")
	}
	for k, v := range c.auth {
		req.Header.Set(k, v)
	}
	res, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 64<<10))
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

func backoff(attempt int) time.Duration {
	if attempt > 6 {
		attempt = 6
	}
	base := 200 * time.Millisecond * time.Duration(1<<attempt)
	if base > 30*time.Second {
		base = 30 * time.Second
	}
	jitter := time.Duration(rand.Int64N(int64(base/2 + 1)))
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
