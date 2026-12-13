package deliver

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestTenantHeadersAndGzip(t *testing.T) {
	var mu sync.Mutex
	var got []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("AccountID") == "" || r.Header.Get("ProjectID") != "0" {
			t.Errorf("headers account %s project %s", r.Header.Get("AccountID"), r.Header.Get("ProjectID"))
		}
		if r.URL.Query().Get("_time_field") != "_time" || r.URL.Query().Get("_msg_field") != "msg" {
			t.Errorf("query %s", r.URL.RawQuery)
		}
		if !strings.Contains(r.URL.Query().Get("_stream_fields"), "service_name") {
			t.Errorf("streams %s", r.URL.RawQuery)
		}
		var reader io.Reader = r.Body
		if r.Header.Get("Content-Encoding") == "gzip" {
			z, err := gzip.NewReader(r.Body)
			if err != nil {
				t.Fatal(err)
			}
			defer z.Close()
			reader = z
		}
		body, _ := io.ReadAll(reader)
		mu.Lock()
		got = append(got, r.Header.Get("AccountID")+":"+strings.TrimSpace(string(body)))
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	c, err := New(Options{URL: srv.URL, Timeout: time.Second, Gzip: true, MsgField: "msg", StreamFields: []string{"service_name", "service_id", "namespace_id"}})
	if err != nil {
		t.Fatal(err)
	}
	line := []byte(`{"logs_account_id":"2","msg":"handled request","_time":"2026-11-04T06:08:21.9160368Z"}`)
	if err := c.Send(context.Background(), 2, [][]byte{line}); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 || !strings.HasPrefix(got[0], "2:") {
		t.Fatalf("%q", got)
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(strings.TrimPrefix(got[0], "2:")), &obj); err != nil {
		t.Fatal(err)
	}
	if obj["logs_account_id"] != "2" {
		t.Fatalf("account field %#v", obj["logs_account_id"])
	}
}

func TestRetryThenOK(t *testing.T) {
	var n int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		n++
		if n == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	c, err := New(Options{URL: srv.URL, Timeout: time.Second, MsgField: "msg", StreamFields: []string{"service_id"}})
	if err != nil {
		t.Fatal(err)
	}
	var retries int
	c.OnRetry = func() { retries++ }
	if err := c.Send(context.Background(), 1, [][]byte{[]byte(`{"a":1}`)}); err != nil {
		t.Fatal(err)
	}
	if n != 2 || retries != 1 {
		t.Fatalf("requests %d retries %d", n, retries)
	}
}

func TestRejectedDoesNotRetry(t *testing.T) {
	var n int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		n++
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()
	c, err := New(Options{URL: srv.URL, Timeout: time.Second, MsgField: "msg", StreamFields: []string{"service_id"}})
	if err != nil {
		t.Fatal(err)
	}
	err = c.Send(context.Background(), 1, [][]byte{[]byte(`{"a":1}`)})
	if !strings.Contains(err.Error(), "rejected") || n != 1 {
		t.Fatalf("n %d err %v", n, err)
	}
}

func TestAmbiguousTimeoutIsRetried(t *testing.T) {
	var n int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		n++
		if n == 1 {
			hj, ok := w.(http.Hijacker)
			if !ok {
				t.Fatal("no hijack")
			}
			conn, _, _ := hj.Hijack()
			conn.Close()
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	c, err := New(Options{URL: srv.URL, Timeout: time.Second, MsgField: "msg", StreamFields: []string{"service_id"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Send(context.Background(), 4, [][]byte{[]byte(`{"a":1}`)}); err != nil {
		t.Fatal(err)
	}
	if n < 2 {
		t.Fatalf("duplicate delivery was not retried, requests %d", n)
	}
}

func BenchmarkSend(b *testing.B) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	c, err := New(Options{URL: srv.URL, Timeout: time.Second, MsgField: "msg", StreamFields: []string{"service_id"}})
	if err != nil {
		b.Fatal(err)
	}
	line := []byte(`{"logs_account_id":"2","msg":"handled request"}`)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := c.Send(context.Background(), 2, [][]byte{line}); err != nil {
			b.Fatal(err)
		}
	}
}

func TestBatchRedirectAndNewlines(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/insert/jsonline" {
			t.Error("followed log redirect")
			return
		}
		http.Redirect(w, r, "/other", http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	c, err := New(Options{URL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	payload, err := c.encode([][]byte{[]byte("{}\n"), []byte("{}")})
	if err != nil || string(payload) != "{}\n{}\n" {
		t.Fatalf("encode: %q %v", payload, err)
	}
	if err := c.post(t.Context(), 1, payload); err == nil {
		t.Fatal("redirect acknowledged as delivery")
	}
}
