// Package parse pulls the tenant and timestamp out of one Caddy access line
// and attaches a VictoriaLogs _time field, without rebuilding the nested JSON.
package parse

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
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
// with a _time field added. Nested fields are not decoded.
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
	body := injectTime(line, ts)
	return Record{Account: account, Body: body}, nil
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
