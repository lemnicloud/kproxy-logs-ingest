// Package parse pulls the tenant and timestamp out of one Caddy access line
// and attaches a VictoriaLogs _time field, without rebuilding the nested JSON.
package parse

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Record is one accepted access line, ready to store and send.
type Record struct {
	Account uint32
	Body    []byte
}

var (
	// ErrBadJSON means the line is not one JSON object.
	ErrBadJSON = errors.New("record is not a JSON object")
	// ErrBadAccount means logs_account_id is missing or not a canonical decimal string.
	ErrBadAccount = errors.New("logs_account_id is not a canonical unsigned decimal string")
	// ErrBadTime means ts is missing or not a non-negative decimal unix time.
	ErrBadTime = errors.New("ts is not a valid unix timestamp")
)

type probe struct {
	TS      json.RawMessage `json:"ts"`
	Account json.RawMessage `json:"logs_account_id"`
}

// Prepare validates the tenant and timestamp, and returns the original object
// with a _time field added. The top-level msg is replaced with the request
// line so VictoriaLogs _msg is not Caddy's constant "handled request".
// Nested fields are copied through as JSON.
func Prepare(line []byte) (Record, error) {
	line = bytes.TrimSpace(line)
	if len(line) == 0 || line[0] != '{' || line[len(line)-1] != '}' {
		return Record{}, ErrBadJSON
	}
	var p probe
	if err := json.Unmarshal(line, &p); err != nil {
		return Record{}, ErrBadJSON
	}
	account, err := accountID(p.Account)
	if err != nil {
		return Record{}, err
	}
	ts, err := unixTime(p.TS)
	if err != nil {
		return Record{}, err
	}
	line = flattenHeaderMaps(line)
	body := injectTime(line, ts)
	if msg, ok := accessSummary(line); ok {
		body = setTopLevelString(body, "msg", msg)
	}
	body = setTopLevelString(body, "source", "http")
	return Record{Account: account, Body: body}, nil
}

type accessFields struct {
	Request struct {
		Method   string `json:"method"`
		URI      string `json:"uri"`
		Proto    string `json:"proto"`
		ClientIP string `json:"client_ip"`
		RemoteIP string `json:"remote_ip"`
		Headers  struct {
			Referer   string `json:"Referer"`
			UserAgent string `json:"User-Agent"`
		} `json:"headers"`
	} `json:"request"`
	UserID   string          `json:"user_id"`
	Status   json.RawMessage `json:"status"`
	Duration json.RawMessage `json:"duration"`
	Size     json.RawMessage `json:"size"`
}

// accessSummary builds an Apache combined line, plus the duration at the end.
// Time stays in _time. The host is left out. The path is Caddy's uri, query included.
// 127.0.0.1 - - "GET /api/health HTTP/1.1" 200 2326 "https://example/" "Mozilla/5.0" 14ms
func accessSummary(line []byte) (string, bool) {
	var a accessFields
	if err := json.Unmarshal(line, &a); err != nil {
		return "", false
	}
	client := a.Request.ClientIP
	if client == "" {
		client = a.Request.RemoteIP
	}
	request := strings.TrimSpace(a.Request.Method + " " + a.Request.URI + " " + a.Request.Proto)
	status := rawNumber(a.Status)
	size := apacheBytes(a.Size)
	dur := formatDuration(a.Duration)
	if client == "" && strings.TrimSpace(request) == "" && status == "" && dur == "" && a.Request.Headers.Referer == "" && a.Request.Headers.UserAgent == "" {
		return "", false
	}
	var b strings.Builder
	writePart(&b, dash(client))
	writePart(&b, "-")
	writePart(&b, dash(a.UserID))
	writePart(&b, strconv.Quote(dash(strings.TrimSpace(request))))
	writePart(&b, dash(status))
	writePart(&b, size)
	writePart(&b, strconv.Quote(dash(a.Request.Headers.Referer)))
	writePart(&b, strconv.Quote(dash(a.Request.Headers.UserAgent)))
	writePart(&b, dur)
	return b.String(), b.Len() > 0
}

func dash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// apacheBytes is Apache's %b: the response size, or "-" when it is zero or missing.
func apacheBytes(raw json.RawMessage) string {
	s := rawNumber(raw)
	if s == "" || s == "0" || strings.ContainsAny(s, ".eE") {
		return "-"
	}
	return s
}

// flattenHeaderMaps turns Caddy's header arrays into one string per name.
// A single value is that string. Repeated values are joined with a newline.
// request.headers and resp_headers are the maps Caddy writes this way.
func flattenHeaderMaps(object []byte) []byte {
	type repl struct {
		start int
		end   int
		raw   []byte
	}
	var found []repl
	for _, path := range [][]string{{"request", "headers"}, {"resp_headers"}} {
		start, end, ok := findPath(object, path...)
		if !ok {
			continue
		}
		flat, changed := flattenHeaderObject(object[start:end])
		if !changed {
			continue
		}
		found = append(found, repl{start, end, flat})
	}
	sort.Slice(found, func(i, j int) bool { return found[i].start > found[j].start })
	for _, r := range found {
		next := make([]byte, 0, len(object)-(r.end-r.start)+len(r.raw))
		next = append(next, object[:r.start]...)
		next = append(next, r.raw...)
		next = append(next, object[r.end:]...)
		object = next
	}
	return object
}

func flattenHeaderObject(raw []byte) ([]byte, bool) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil || tok != json.Delim('{') {
		return raw, false
	}
	var buf bytes.Buffer
	buf.WriteByte('{')
	first := true
	changed := false
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return raw, false
		}
		key, ok := keyTok.(string)
		if !ok {
			return raw, false
		}
		var val json.RawMessage
		if err := dec.Decode(&val); err != nil {
			return raw, false
		}
		flat, did := flattenHeaderValue(val)
		if did {
			changed = true
		}
		if !first {
			buf.WriteByte(',')
		}
		first = false
		buf.WriteString(strconv.Quote(key))
		buf.WriteByte(':')
		buf.Write(flat)
	}
	if !changed {
		return raw, false
	}
	buf.WriteByte('}')
	return buf.Bytes(), true
}

func flattenHeaderValue(val json.RawMessage) ([]byte, bool) {
	val = bytes.TrimSpace(val)
	if len(val) == 0 || val[0] != '[' {
		return val, false
	}
	var items []json.RawMessage
	if err := json.Unmarshal(val, &items); err != nil {
		return val, false
	}
	parts := make([]string, len(items))
	for i, item := range items {
		item = bytes.TrimSpace(item)
		if len(item) == 0 || item[0] != '"' {
			return val, false
		}
		if err := json.Unmarshal(item, &parts[i]); err != nil {
			return val, false
		}
	}
	out, err := json.Marshal(strings.Join(parts, "\n"))
	if err != nil {
		return val, false
	}
	return out, true
}

func findPath(object []byte, path ...string) (int, int, bool) {
	if len(object) == 0 || object[0] != '{' || len(path) == 0 {
		return 0, 0, false
	}
	return findInObject(object, 0, path)
}

func findInObject(object []byte, at int, path []string) (int, int, bool) {
	if at >= len(object) || object[at] != '{' {
		return 0, 0, false
	}
	depth := 1
	for i := at + 1; i < len(object) && depth > 0; {
		switch object[i] {
		case ' ', '\n', '\r', '\t', ',', ':':
			i++
		case '{', '[':
			depth++
			i++
		case '}', ']':
			depth--
			i++
		case '"':
			s, e, err := jsonString(object, i)
			if err != nil {
				return 0, 0, false
			}
			if depth == 1 && unquoted(object[s:e]) == path[0] && isKey(object, e) {
				j := skipSpace(object, e)
				j = skipSpace(object, j+1)
				vs, ve, ok := valueSpan(object, j)
				if !ok {
					return 0, 0, false
				}
				if len(path) == 1 {
					return vs, ve, true
				}
				return findInObject(object, vs, path[1:])
			}
			i = e
		default:
			i++
		}
	}
	return 0, 0, false
}

func valueSpan(object []byte, i int) (int, int, bool) {
	if i >= len(object) {
		return 0, 0, false
	}
	switch object[i] {
	case '"':
		s, e, err := jsonString(object, i)
		return s, e, err == nil
	case '{', '[':
		open := object[i]
		close := byte('}')
		if open == '[' {
			close = ']'
		}
		depth := 0
		inStr := false
		for j := i; j < len(object); j++ {
			c := object[j]
			if inStr {
				if c == '\\' {
					j++
					continue
				}
				if c == '"' {
					inStr = false
				}
				continue
			}
			switch c {
			case '"':
				inStr = true
			case open:
				depth++
			case close:
				depth--
				if depth == 0 {
					return i, j + 1, true
				}
			}
		}
		return 0, 0, false
	default:
		j := i
		for j < len(object) {
			switch object[j] {
			case ',', '}', ']', ' ', '\n', '\r', '\t':
				return i, j, j > i
			}
			j++
		}
		return i, len(object), j > i
	}
}

func writePart(b *strings.Builder, part string) {
	if part == "" {
		return
	}
	if b.Len() > 0 {
		b.WriteByte(' ')
	}
	b.WriteString(part)
}

func rawNumber(raw json.RawMessage) string {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" || s[0] == '"' {
		return ""
	}
	return s
}

// formatDuration reads Caddy's duration, which is seconds, and prints a short unit.
func formatDuration(raw json.RawMessage) string {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" || s[0] == '"' {
		return ""
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || v < 0 || math.IsNaN(v) || math.IsInf(v, 0) {
		return ""
	}
	if v == 0 {
		return "0ms"
	}
	switch {
	case v >= 10:
		return strconv.FormatFloat(v, 'f', 0, 64) + "s"
	case v >= 1:
		return strconv.FormatFloat(v, 'f', 3, 64) + "s"
	case v >= 0.0005:
		return strconv.FormatFloat(math.Round(v*1000), 'f', 0, 64) + "ms"
	default:
		return strconv.FormatFloat(math.Round(v*1e6), 'f', 0, 64) + "us"
	}
}

// accountID requires a JSON string of canonical base-10 digits that fits in uint32.
func accountID(raw json.RawMessage) (uint32, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return 0, fmt.Errorf("%w: missing", ErrBadAccount)
	}
	if raw[0] != '"' {
		return 0, fmt.Errorf("%w: must be a JSON string", ErrBadAccount)
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return 0, fmt.Errorf("%w: %v", ErrBadAccount, err)
	}
	if s == "" {
		return 0, fmt.Errorf("%w: empty", ErrBadAccount)
	}
	if s != "0" && (s[0] == '0' || strings.ContainsAny(s, "+-eE.")) {
		return 0, fmt.Errorf("%w: not canonical", ErrBadAccount)
	}
	n, err := strconv.ParseUint(s, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("%w: %v", ErrBadAccount, err)
	}
	return uint32(n), nil
}

// unixTime reads a JSON number as text. Fractional digits become nanoseconds
// by padding or truncation, not by floating-point rounding.
func unixTime(raw json.RawMessage) (time.Time, error) {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" || s[0] == '"' {
		return time.Time{}, ErrBadTime
	}
	if strings.ContainsAny(s, "+-eE") {
		return time.Time{}, ErrBadTime
	}
	secText, frac, hasFrac := strings.Cut(s, ".")
	if secText == "" || strings.Count(s, ".") > 1 {
		return time.Time{}, ErrBadTime
	}
	sec, err := strconv.ParseInt(secText, 10, 64)
	if err != nil {
		return time.Time{}, ErrBadTime
	}
	var nsec int64
	if hasFrac {
		if frac == "" || strings.Trim(frac, "0123456789") != "" {
			return time.Time{}, ErrBadTime
		}
		if len(frac) > 9 {
			frac = frac[:9]
		}
		for len(frac) < 9 {
			frac += "0"
		}
		nsec, err = strconv.ParseInt(frac, 10, 64)
		if err != nil {
			return time.Time{}, ErrBadTime
		}
	}
	return time.Unix(sec, nsec).UTC(), nil
}

// setTopLevelString replaces one top-level string field. A nested field with the
// same name is left untouched. A missing field is inserted before the final brace.
func setTopLevelString(object []byte, key, value string) []byte {
	quoted := strconv.Quote(value)
	start, end, ok := findTopLevelString(object, key)
	if ok {
		out := make([]byte, 0, len(object)-(end-start)+len(quoted))
		out = append(out, object[:start]...)
		out = append(out, quoted...)
		out = append(out, object[end:]...)
		return out
	}
	if start < 0 {
		return object
	}
	field := append([]byte(`"`+key+`":`), quoted...)
	out := make([]byte, 0, len(object)+len(field)+1)
	out = append(out, object[:len(object)-1]...)
	if len(bytes.TrimSpace(object)) > 2 {
		out = append(out, ',')
	}
	out = append(out, field...)
	out = append(out, '}')
	return out
}

func findTopLevelString(object []byte, key string) (start, end int, ok bool) {
	if len(object) == 0 || object[0] != '{' {
		return 0, 0, false
	}
	depth := 1
	for i := 1; i < len(object) && depth > 0; {
		switch object[i] {
		case ' ', '\n', '\r', '\t', ',', ':':
			i++
		case '{', '[':
			depth++
			i++
		case '}', ']':
			depth--
			i++
		case '"':
			s, e, err := jsonString(object, i)
			if err != nil {
				return 0, 0, false
			}
			if depth == 1 && unquoted(object[s:e]) == key && isKey(object, e) {
				j := skipSpace(object, e)
				j = skipSpace(object, j+1) // past ':'
				if j < len(object) && object[j] == '"' {
					vs, ve, err := jsonString(object, j)
					if err != nil {
						return 0, 0, false
					}
					return vs, ve, true
				}
				return -1, 0, false
			}
			i = e
		default:
			i++
		}
	}
	return 0, 0, false
}

func jsonString(b []byte, i int) (int, int, error) {
	if i >= len(b) || b[i] != '"' {
		return 0, 0, errors.New("not a string")
	}
	for j := i + 1; j < len(b); j++ {
		if b[j] == '\\' {
			j++
			continue
		}
		if b[j] == '"' {
			return i, j + 1, nil
		}
	}
	return 0, 0, errors.New("unterminated string")
}

func unquoted(token []byte) string {
	if len(token) >= 2 && !bytes.Contains(token, []byte{'\\'}) {
		return string(token[1 : len(token)-1])
	}
	var s string
	if json.Unmarshal(token, &s) != nil {
		return ""
	}
	return s
}

func isKey(object []byte, after int) bool {
	j := skipSpace(object, after)
	return j < len(object) && object[j] == ':'
}

func skipSpace(object []byte, i int) int {
	for i < len(object) {
		switch object[i] {
		case ' ', '\n', '\r', '\t':
			i++
		default:
			return i
		}
	}
	return i
}

func injectTime(object []byte, ts time.Time) []byte {
	stamp := ts.Format(time.RFC3339Nano)
	out := make([]byte, 0, len(object)+len(stamp)+12)
	out = append(out, object[:len(object)-1]...)
	if len(object) > 2 {
		out = append(out, ',')
	}
	out = append(out, `"_time":"`...)
	out = append(out, stamp...)
	out = append(out, '"', '}')
	return out
}
