package parse

import (
	"strings"
	"testing"
	"time"
)

const canonical = `{"level":"info","ts":1793772501.9160368,"logger":"http.log.access","msg":"handled request","request":{"remote_ip":"182.253.127.171","remote_port":"3280","client_ip":"182.253.127.171","proto":"HTTP/2.0","method":"GET","host":"angelsteam--lemniskett.in.angelcloud.lemniskett.moe","uri":"/","headers":{"Cookie":["REDACTED"],"User-Agent":["Mozilla/5.0"],"Referer":["https://example.test/"],"Accept":["text/html","application/xhtml+xml"],"msg":["handled request"]},"tls":{"resumed":false,"version":772,"cipher_suite":4865,"proto":"h2","server_name":"my-app--angel.in.angelcloud.lemniskett.moe","ech":false}},"bytes_read":0,"user_id":"","duration":0.014024068,"size":27244,"status":200,"resp_headers":{"Content-Type":["text/html; charset=utf-8"]},"service_name":"angelsteam","service_id":"61ii7f54r7o9boj","namespace_id":"a9fzialanx32akt","logs_account_id":"2"}`

func TestCanonicalPreservesFields(t *testing.T) {
	rec, err := Prepare([]byte(canonical))
	if err != nil {
		t.Fatal(err)
	}
	if rec.Account != 2 {
		t.Fatalf("account %d", rec.Account)
	}
	body := string(rec.Body)
	for _, field := range []string{
		`"level":"info"`,
		`"logger":"http.log.access"`,
		`"msg":"182.253.127.171 - - \"GET / HTTP/2.0\" 200 27244 \"https://example.test/\" \"Mozilla/5.0\" 14ms"`,
		`"Cookie":"REDACTED"`,
		`"User-Agent":"Mozilla/5.0"`,
		`"Accept":"text/html\napplication/xhtml+xml"`,
		`"Content-Type":"text/html; charset=utf-8"`,
		`"service_name":"angelsteam"`,
		`"service_id":"61ii7f54r7o9boj"`,
		`"namespace_id":"a9fzialanx32akt"`,
		`"logs_account_id":"2"`,
		`"source":"http"`,
		`"status":200`,
		`"ts":1793772501.9160368`,
		`"cipher_suite":4865`,
	} {
		if !strings.Contains(body, field) {
			t.Fatalf("missing %s in %s", field, body)
		}
	}
	if strings.Contains(body, `"Cookie":["REDACTED"]`) || strings.Contains(body, `"Content-Type":["text/html; charset=utf-8"]`) {
		t.Fatalf("header still an array: %s", body)
	}
	if strings.Count(body, `"msg":"handled request"`) != 1 {
		t.Fatalf("nested msg changed: %s", body)
	}
	if !strings.Contains(body, `"_time":"2026-11-04T06:08:21.9160368Z"`) {
		t.Fatalf("time field: %s", body[len(body)-80:])
	}
}

func TestAccountIDs(t *testing.T) {
	ok := []struct {
		in   string
		want uint32
	}{
		{`{"ts":1,"logs_account_id":"0"}`, 0},
		{`{"ts":1,"logs_account_id":"1"}`, 1},
		{`{"ts":1,"logs_account_id":"2"}`, 2},
		{`{"ts":1,"logs_account_id":"42"}`, 42},
		{`{"ts":1,"logs_account_id":"4294967295"}`, 4294967295},
	}
	for _, tc := range ok {
		rec, err := Prepare([]byte(tc.in))
		if err != nil {
			t.Fatalf("%s: %v", tc.in, err)
		}
		if rec.Account != tc.want {
			t.Fatalf("%s account %d", tc.in, rec.Account)
		}
	}
	bad := []string{
		`{"ts":1}`,
		`{"ts":1,"logs_account_id":""}`,
		`{"ts":1,"logs_account_id":"02"}`,
		`{"ts":1,"logs_account_id":"-1"}`,
		`{"ts":1,"logs_account_id":"1.5"}`,
		`{"ts":1,"logs_account_id":2}`,
		`{"ts":1,"logs_account_id":"4294967296"}`,
		`{"ts":1,"logs_account_id":"nope"}`,
		`not json`,
	}
	for _, in := range bad {
		if _, err := Prepare([]byte(in)); err == nil {
			t.Fatalf("accepted %s", in)
		}
	}
}

func TestTimestampPrecision(t *testing.T) {
	rec, err := Prepare([]byte(`{"ts":1793772501.9160368,"logs_account_id":"2"}`))
	if err != nil {
		t.Fatal(err)
	}
	want := time.Date(2026, 11, 4, 6, 8, 21, 916036800, time.UTC)
	got := want.Format(time.RFC3339Nano)
	if !strings.Contains(string(rec.Body), got) {
		t.Fatalf("body %s", rec.Body)
	}
	if _, err := Prepare([]byte(`{"ts":-1,"logs_account_id":"1"}`)); err == nil {
		t.Fatal("accepted negative ts")
	}
	if _, err := Prepare([]byte(`{"ts":"1793772501","logs_account_id":"1"}`)); err == nil {
		t.Fatal("accepted string ts")
	}
}

func BenchmarkPrepare(b *testing.B) {
	line := []byte(canonical)
	b.ReportAllocs()
	b.SetBytes(int64(len(line)))
	for i := 0; i < b.N; i++ {
		if _, err := Prepare(line); err != nil {
			b.Fatal(err)
		}
	}
}
