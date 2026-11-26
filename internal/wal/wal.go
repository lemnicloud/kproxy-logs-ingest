// Package wal is a durable append-only queue of accepted access records.
//
// A record is in a segment file before the source checkpoint may move past it.
// Each append is fsynced. A crash can leave a torn frame at the end of the
// active segment. That frame fails its checksum and is truncated. The source
// checkpoint is still behind it, so the tail reads the line again.
//
// Delivery is at least once. A segment is deleted only after every frame in
// it has been acknowledged. Acknowledgements may complete out of order. The
// contiguous prefix is what advances.
package wal

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
)

const (
	magicSize  = 4
	headerSize = 12
	segRotate  = 16 << 20
)

var magic = [magicSize]byte{'C', 'V', 'L', '1'}

// ErrFull means the queue is at its configured disk limit.
var ErrFull = errors.New("local queue is full")

// ErrCorrupt means a frame that should have been complete failed its checksum.
var ErrCorrupt = errors.New("local queue frame is corrupt")

// Pos identifies a frame inside a segment.
type Pos struct {
	Seg uint64
	Off int64
}

// Record is one queued access line.
type Record struct {
	Pos     Pos
	Account uint32
	Body    []byte
	Frame   int
}

type segment struct {
	id   uint64
	size int64
	ack  int64
	done map[int64]int
	file *os.File
}

// Log is the on-disk queue.
type Log struct {
	mu     sync.Mutex
	dir    string
	max    int64
	used   int64
	active *segment
	segs   map[uint64]*segment
}

type ackState struct {
	Acked map[string]int64 `json:"acked"`
}

// Open creates or recovers the queue in dir.
func Open(dir string, max int64) (*Log, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	if err := syncDirectory(filepath.Dir(dir)); err != nil {
		return nil, err
	}
	state, err := readAck(filepath.Join(dir, "ack.json"))
	if err != nil {
		return nil, err
	}
	names, err := filepath.Glob(filepath.Join(dir, "*.seg"))
	if err != nil {
		return nil, err
	}
	sort.Strings(names)
	l := &Log{dir: dir, max: max, segs: map[uint64]*segment{}}
	var maxID uint64
	for _, name := range names {
		base := filepath.Base(name)
		id, err := strconv.ParseUint(base[:len(base)-4], 16, 64)
		if err != nil {
			return nil, fmt.Errorf("segment name %s: %w", base, err)
		}
		if id > maxID {
			maxID = id
		}
		f, err := os.OpenFile(name, os.O_RDWR, 0o600)
		if err != nil {
			return nil, err
		}
		info, err := f.Stat()
		if err != nil {
			f.Close()
			return nil, err
		}
		seg := &segment{id: id, size: info.Size(), ack: state.Acked[base], done: map[int64]int{}, file: f}
		if seg.ack > seg.size {
			f.Close()
			return nil, fmt.Errorf("ack for segment %s is past the end", base)
		}
		end, err := seg.truncateTorn()
		if err != nil {
			f.Close()
			return nil, err
		}
		seg.size = end
		l.segs[id] = seg
		l.used += seg.size
	}
	if len(l.segs) == 0 {
		if err := l.rotateLocked(); err != nil {
			return nil, err
		}
	} else {
		l.active = l.segs[maxID]
	}
	return l, nil
}

// Close closes segment files.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	var err error
	for _, seg := range l.segs {
		if cerr := seg.file.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}
	return err
}

// Append writes one record and returns its position. It isn't durable until
// Sync. The body is the JSON object without a trailing newline.
func (l *Log) Append(account uint32, body []byte) (Record, error) {
	payload := make([]byte, 4+len(body))
	binary.LittleEndian.PutUint32(payload[:4], account)
	copy(payload[4:], body)
	frame := headerSize + len(payload)

	l.mu.Lock()
	defer l.mu.Unlock()
	// Small queues can fill before the normal segment rotation threshold.
	// Reclaim an entirely delivered active segment so admission can recover.
	if l.used+int64(frame) > l.max && l.active.size > 0 && l.active.ack == l.active.size {
		if err := l.rotateLocked(); err != nil {
			return Record{}, err
		}
		if err := l.dropSealedLocked(); err != nil {
			return Record{}, err
		}
	}
	if l.used+int64(frame) > l.max {
		return Record{}, ErrFull
	}
	if l.active.size > segRotate {
		if err := l.rotateLocked(); err != nil {
			return Record{}, err
		}
	}
	off := l.active.size
	if err := writeFrame(l.active.file, off, payload); err != nil {
		return Record{}, err
	}
	l.active.size += int64(frame)
	l.used += int64(frame)
	return Record{Pos: Pos{Seg: l.active.id, Off: off}, Account: account, Body: append([]byte(nil), body...), Frame: frame}, nil
}

// Sync makes every appended record durable. Syncing a group of records at once
// is what lets the queue keep up with a busy edge.
func (l *Log) Sync() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.active.file.Sync()
}

// Replay returns every record that has not been acknowledged.
func (l *Log) Replay() ([]Record, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	ids := make([]uint64, 0, len(l.segs))
	for id := range l.segs {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	var out []Record
	for _, id := range ids {
		seg := l.segs[id]
		recs, err := seg.readFrom(seg.ack)
		if err != nil {
			return nil, err
		}
		out = append(out, recs...)
	}
	return out, nil
}

// ReplayFrom returns the unacknowledged records at or after from, so a reader that
// remembers how far it got doesn't read the whole queue again. The zero Pos reads all.
func (l *Log) ReplayFrom(from Pos) ([]Record, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	ids := make([]uint64, 0, len(l.segs))
	for id := range l.segs {
		if id >= from.Seg {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	var out []Record
	for _, id := range ids {
		seg := l.segs[id]
		start := seg.ack
		if id == from.Seg && from.Off > start {
			start = from.Off
		}
		if start >= seg.size {
			continue
		}
		recs, err := seg.readFrom(start)
		if err != nil {
			return nil, err
		}
		out = append(out, recs...)
	}
	return out, nil
}

// MarkDelivered records that the frame at pos, of the given size, is stored
// in VictoriaLogs. The contiguous prefix of each segment is then discarded.
func (l *Log) MarkDelivered(pos Pos, frame int) error {
	return l.MarkDeliveredBatch([]Pos{pos}, []int{frame})
}

// MarkDeliveredBatch is MarkDelivered for one batch, recording them all in one write.
func (l *Log) MarkDeliveredBatch(positions []Pos, frames []int) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	for i, pos := range positions {
		seg := l.segs[pos.Seg]
		if seg == nil {
			return fmt.Errorf("unknown segment %d", pos.Seg)
		}
		if pos.Off < seg.ack {
			continue
		}
		seg.done[pos.Off] = frames[i]
		for {
			size, ok := seg.done[seg.ack]
			if !ok {
				break
			}
			delete(seg.done, seg.ack)
			seg.ack += int64(size)
		}
	}
	if err := l.writeAckLocked(); err != nil {
		return err
	}
	return l.dropSealedLocked()
}

// Used is the current queue size in bytes.
func (l *Log) Used() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.used
}

func (l *Log) rotateLocked() error {
	var next uint64 = 1
	if l.active != nil {
		// Sync only reaches the active segment.
		if err := l.active.file.Sync(); err != nil {
			return err
		}
		next = l.active.id + 1
	}
	path := filepath.Join(l.dir, fmt.Sprintf("%016x.seg", next))
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	// Persist the new filename before Sync can acknowledge its contents.
	if err := syncDirectory(l.dir); err != nil {
		f.Close()
		return err
	}
	seg := &segment{id: next, done: map[int64]int{}, file: f}
	l.segs[next] = seg
	l.active = seg
	return nil
}

func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func writeFrame(f *os.File, off int64, payload []byte) error {
	var hdr [headerSize]byte
	copy(hdr[:4], magic[:])
	binary.LittleEndian.PutUint32(hdr[4:8], uint32(len(payload)))
	binary.LittleEndian.PutUint32(hdr[8:12], crc32.ChecksumIEEE(payload))
	if _, err := f.WriteAt(hdr[:], off); err != nil {
		return err
	}
	_, err := f.WriteAt(payload, off+headerSize)
	return err
}

func (s *segment) truncateTorn() (int64, error) {
	end, err := s.scanGood(s.ack)
	if err != nil {
		return 0, err
	}
	if end < s.size {
		if err := s.file.Truncate(end); err != nil {
			return 0, err
		}
	}
	return end, nil
}

func (s *segment) scanGood(from int64) (int64, error) {
	off := from
	for off < s.size {
		_, frame, err := readFrameAt(s.file, s.id, off)
		if err == io.EOF || errors.Is(err, io.ErrUnexpectedEOF) {
			return off, nil
		}
		if err != nil {
			return 0, err
		}
		off += int64(frame)
	}
	return off, nil
}

func (s *segment) readFrom(from int64) ([]Record, error) {
	var out []Record
	off := from
	for off < s.size {
		rec, frame, err := readFrameAt(s.file, s.id, off)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
		off += int64(frame)
	}
	return out, nil
}

func readFrameAt(f *os.File, seg uint64, off int64) (Record, int, error) {
	var hdr [headerSize]byte
	if _, err := io.ReadFull(io.NewSectionReader(f, off, headerSize), hdr[:]); err != nil {
		return Record{}, 0, err
	}
	if [4]byte{hdr[0], hdr[1], hdr[2], hdr[3]} != magic {
		return Record{}, 0, fmt.Errorf("%w: bad magic at segment %d offset %d", ErrCorrupt, seg, off)
	}
	n := binary.LittleEndian.Uint32(hdr[4:8])
	sum := binary.LittleEndian.Uint32(hdr[8:12])
	if n < 4 || n > 16<<20 {
		return Record{}, 0, fmt.Errorf("%w: length %d at segment %d offset %d", ErrCorrupt, n, seg, off)
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(io.NewSectionReader(f, off+headerSize, int64(n)), payload); err != nil {
		return Record{}, 0, err
	}
	if crc32.ChecksumIEEE(payload) != sum {
		return Record{}, 0, fmt.Errorf("%w: checksum at segment %d offset %d", ErrCorrupt, seg, off)
	}
	account := binary.LittleEndian.Uint32(payload[:4])
	body := append([]byte(nil), payload[4:]...)
	return Record{Pos: Pos{Seg: seg, Off: off}, Account: account, Body: body, Frame: headerSize + int(n)}, headerSize + int(n), nil
}

func (l *Log) writeAckLocked() error {
	state := ackState{Acked: map[string]int64{}}
	for id, seg := range l.segs {
		if seg.ack == 0 {
			continue
		}
		state.Acked[fmt.Sprintf("%016x.seg", id)] = seg.ack
	}
	return writeAtomic(filepath.Join(l.dir, "ack.json"), state)
}

func (l *Log) dropSealedLocked() error {
	for id, seg := range l.segs {
		if seg == l.active || seg.ack != seg.size || len(seg.done) != 0 {
			continue
		}
		path := filepath.Join(l.dir, fmt.Sprintf("%016x.seg", id))
		if err := seg.file.Close(); err != nil {
			return err
		}
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return err
		}
		l.used -= seg.size
		delete(l.segs, id)
	}
	return nil
}

func readAck(path string) (ackState, error) {
	b, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return ackState{Acked: map[string]int64{}}, nil
	}
	if err != nil {
		return ackState{}, err
	}
	var state ackState
	if err := json.Unmarshal(b, &state); err != nil {
		return ackState{}, fmt.Errorf("ack file: %w", err)
	}
	if state.Acked == nil {
		state.Acked = map[string]int64{}
	}
	return state, nil
}

func writeAtomic(path string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
