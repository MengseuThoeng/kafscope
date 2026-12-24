package kafka

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"math"
	"slices"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Limits for one Browse call, however large the topic is.
const (
	MaxScan     = 50_000
	ScanTimeout = 15 * time.Second
	// Longer keys and values are cut in lists. Message returns up to
	// maxMessageBytes of each.
	previewBytes    = 8 << 10
	previewHeader   = 1 << 10
	maxMessageBytes = 5 << 20
	// MaxExportBytes is the most a Full browse holds in memory.
	MaxExportBytes = 100 << 20
)

// ErrTooLarge means that a Full browse found more than MaxExportBytes.
var ErrTooLarge = errors.New("the messages are too large together")

type Message struct {
	Partition int32
	Offset    int64
	Time      time.Time
	Key       Data
	Value     Data
	Headers   []Header
	// Failure is nil unless this is a dead letter with headers that say why.
	Failure *Failure
}

type Header struct {
	Key   string
	Value Data
}

// Data is a key or value. Bytes is nil if Kafka stored null, such as the value
// of a deletion in a compacted topic.
type Data struct {
	Bytes []byte
	// Text is false for binary data.
	Text bool
	// Size is the full length. Bytes is shorter if it was cut.
	Size int
	// Decoded is nil if the data has no schema, or the cluster no registry.
	// Bytes always holds the original.
	Decoded *Decoded
}

type BrowseFrom int

const (
	FromNewest BrowseFrom = iota
	FromOldest
	FromOffset
	FromTime
)

type BrowseQuery struct {
	From BrowseFrom
	// Offset is for FromOffset, Time for FromTime.
	Offset int64
	Time   time.Time
	// Partition is nil for all.
	Partition *int32
	// Search keeps messages with this text in the key, value or headers,
	// ignoring case.
	Search string
	// Where keeps messages that meet all conditions.
	Where []Condition
	Limit int
	// Full returns whole keys, values and headers, for an export. Browse fails
	// with ErrTooLarge if they add up to more than MaxExportBytes.
	Full bool
	// Positions continue an earlier call with the same query, by partition.
	Positions map[int32]int64
}

type StopReason string

const (
	StopLimit   StopReason = "limit" // found enough messages
	StopEnd     StopReason = "end"   // read everything
	StopScan    StopReason = "scan_limit"
	StopTimeout StopReason = "timeout"
)

type BrowseResult struct {
	// Messages are sorted by time, newest first for FromNewest and oldest first
	// for all others. Within a partition they keep the order of the offsets.
	Messages []Message
	Stopped  StopReason
	// Scanned counts the messages that were read to find these.
	Scanned int
	// Next continues after these messages. It is nil if there is nothing left.
	Next map[int32]int64
	// Unavailable partitions could not be read, because they are offline.
	Unavailable []int32
}

// scan is the progress in one partition.
type scan struct {
	partition, leader int32
	// low and high are the offsets that are not read yet: from low up to but
	// not including high.
	low, high int64
	found     []Message // matches that are not returned yet, in reading order
	reached   time.Time // time of the last message read
	started   bool
	window    int64
}

func (s *scan) done() bool { return s.low >= s.high }

// Browse reads messages of a topic within the limits above. It is a merge over
// all partitions that reads only as much of each as the order needs.
func (c *Client) Browse(ctx context.Context, topic string, q BrowseQuery) (BrowseResult, error) {
	scanCtx, cancel := context.WithTimeout(ctx, ScanTimeout)
	defer cancel()
	id, scans, unavailable, err := c.startScans(scanCtx, topic, q)
	if err != nil {
		return BrowseResult{}, err
	}

	newest := q.From == FromNewest
	// before is true if a comes first in the result.
	before := func(a, b time.Time) bool {
		if newest {
			return a.After(b)
		}
		return a.Before(b)
	}
	out := BrowseResult{Messages: []Message{}, Unavailable: unavailable}
	read := reader{match: newMatcher(q.Search, q.Where), full: q.Full, decoder: c.decoder()}

	for out.Stopped == "" {
		var best *scan
		for _, s := range scans {
			if len(s.found) > 0 && (best == nil || before(s.found[0].Time, best.found[0].Time)) {
				best = s
			}
		}
		// Partitions that may still hold a message that comes before the best.
		var behind []*scan
		for _, s := range scans {
			if len(s.found) == 0 && !s.done() && (best == nil || !s.started || before(s.reached, best.found[0].Time)) {
				behind = append(behind, s)
			}
		}
		switch {
		case len(out.Messages) == q.Limit:
			out.Stopped = StopLimit
		case len(behind) > 0 && out.Scanned >= MaxScan:
			out.Stopped = StopScan
		case len(behind) > 0:
			n, err := c.advance(scanCtx, topic, id, behind, newest, &read, MaxScan-out.Scanned)
			if err != nil {
				// Running out of time still leaves useful results.
				if ctx.Err() == nil && errors.Is(scanCtx.Err(), context.DeadlineExceeded) && out.Scanned > 0 {
					out.Stopped = StopTimeout
					break
				}
				return BrowseResult{}, err
			}
			out.Scanned += n
		case best != nil:
			out.Messages = append(out.Messages, best.found[0])
			best.found = best.found[1:]
		default:
			out.Stopped = StopEnd
		}
	}

	if out.Stopped == StopScan || out.Stopped == StopTimeout {
		out.Messages = append(out.Messages, takeRest(scans, q.Limit-len(out.Messages), before)...)
	}
	out.Next = positions(scans, newest)
	if out.Next == nil {
		out.Stopped = StopEnd
	}
	return out, nil
}

// takeRest returns matches found before the scan had to stop.
func takeRest(scans []*scan, limit int, before func(a, b time.Time) bool) []Message {
	var out []Message
	for len(out) < limit {
		var best *scan
		for _, s := range scans {
			if len(s.found) > 0 && (best == nil || before(s.found[0].Time, best.found[0].Time)) {
				best = s
			}
		}
		if best == nil {
			break
		}
		out = append(out, best.found[0])
		best.found = best.found[1:]
	}
	return out
}

// positions says where each partition continues, or returns nil at the end.
func positions(scans []*scan, newest bool) map[int32]int64 {
	next, more := map[int32]int64{}, false
	for _, s := range scans {
		more = more || !s.done() || len(s.found) > 0
		switch {
		case newest && len(s.found) > 0:
			next[s.partition] = s.found[0].Offset + 1
		case newest:
			next[s.partition] = s.high
		case len(s.found) > 0:
			next[s.partition] = s.found[0].Offset
		default:
			next[s.partition] = s.low
		}
	}
	if !more {
		return nil
	}
	return next
}

// startScans finds out what there is to read in each partition.
func (c *Client) startScans(ctx context.Context, topic string, q BrowseQuery) (id kadm.TopicID, scans []*scan, unavailable []int32, err error) {
	t, err := c.topicDetail(ctx, topic)
	if err != nil {
		return id, nil, nil, err
	}
	if q.Partition != nil {
		if _, ok := t.Partitions[*q.Partition]; !ok {
			return id, nil, nil, kerr.UnknownTopicOrPartition
		}
	}
	start, err := c.adm.ListStartOffsets(ctx, topic)
	if err != nil && len(start) == 0 {
		return id, nil, nil, err
	}
	// The end of what is committed, so that open transactions are left out.
	end, err := c.adm.ListCommittedOffsets(ctx, topic)
	if err != nil && len(end) == 0 {
		return id, nil, nil, err
	}
	var from kadm.ListedOffsets
	if q.From == FromTime && q.Positions == nil {
		if from, err = c.adm.ListOffsetsAfterMilli(ctx, q.Time.UnixMilli(), topic); err != nil && len(from) == 0 {
			return id, nil, nil, err
		}
	}

	for _, p := range t.Partitions.Sorted() {
		if q.Partition != nil && p.Partition != *q.Partition {
			continue
		}
		low, high := offset(start, topic, p.Partition), offset(end, topic, p.Partition)
		first := low
		if from != nil {
			first = offset(from, topic, p.Partition)
		}
		if p.Leader < 0 || low == nil || high == nil || first == nil {
			unavailable = append(unavailable, p.Partition)
			continue
		}
		s := &scan{partition: p.Partition, leader: p.Leader, low: max(*low, *first), high: *high}
		if q.From == FromOffset {
			s.low = max(s.low, q.Offset)
		}
		if at, ok := q.Positions[p.Partition]; ok {
			if q.From == FromNewest {
				s.high = min(s.high, at)
			} else {
				s.low = max(s.low, at)
			}
		}
		scans = append(scans, s)
	}

	// Enough for a full result if messages are spread evenly.
	window := max(20, int64(2*q.Limit/max(1, len(scans))))
	switch {
	case q.Full:
		window = min(window, maxFullWindow)
	case newMatcher(q.Search, q.Where).filters():
		window = max(window, 500)
	}
	for _, s := range scans {
		s.window = window
	}
	return t.ID, scans, unavailable, nil
}

func (c *Client) topicDetail(ctx context.Context, topic string) (kadm.TopicDetail, error) {
	meta, err := c.adm.Metadata(ctx, topic)
	if err != nil {
		return kadm.TopicDetail{}, err
	}
	t := meta.Topics[topic]
	return t, t.Err
}

// maxFullWindow keeps a Full browse from reading much more than it returns.
const maxFullWindow = 500

// reader picks the messages to keep and copies them.
type reader struct {
	match   matcher
	decoder *decoder
	full    bool
	// size counts the bytes kept by a full read. Brokers are read at the same time.
	size atomic.Int64
}

// keep returns nil for a message that does not match, or is too much.
func (r *reader) keep(ctx context.Context, rec *kgo.Record) *Message {
	if !r.full {
		return r.decoder.message(ctx, rec, r.match, previewBytes, previewHeader)
	}
	if r.size.Load() > MaxExportBytes {
		return nil
	}
	m := r.decoder.message(ctx, rec, r.match, math.MaxInt, math.MaxInt)
	if m == nil {
		return nil
	}
	size := len(rec.Key) + len(rec.Value)
	for _, h := range rec.Headers {
		size += len(h.Key) + len(h.Value)
	}
	for _, d := range []*Decoded{m.Key.Decoded, m.Value.Decoded} {
		if d != nil {
			size += d.Size
		}
	}
	if r.size.Add(int64(size)) > MaxExportBytes {
		return nil
	}
	return m
}

// advance reads the next part of each scan, at most budget messages in total,
// and returns how many it read. After an error the scans are unchanged.
func (c *Client) advance(ctx context.Context, topic string, id kadm.TopicID, scans []*scan, newest bool, read *reader, budget int) (int, error) {
	scans = scans[:min(len(scans), budget)]
	share := int64(budget / len(scans))
	ranges := make([]*fetchRange, len(scans))
	type part struct {
		scanned int
		reached time.Time
		found   []Message
	}
	parts := make([]part, len(scans))
	for i, s := range scans {
		size := min(s.window, share)
		r := &fetchRange{partition: s.partition, leader: s.leader, start: s.low, end: min(s.low+size, s.high)}
		if newest {
			r.start, r.end = max(s.high-size, s.low), s.high
		}
		p := &parts[i]
		r.visit = func(rec *kgo.Record) {
			if p.scanned == 0 || !newest {
				p.reached = rec.Timestamp
			}
			p.scanned++
			if m := read.keep(ctx, rec); m != nil {
				p.found = append(p.found, *m)
			}
		}
		ranges[i] = r
	}
	if err := c.fetchRanges(ctx, topic, id, ranges); err != nil {
		return 0, err
	}
	if read.size.Load() > MaxExportBytes {
		return 0, ErrTooLarge
	}

	scanned := 0
	for i, s := range scans {
		p := parts[i]
		if newest {
			slices.Reverse(p.found)
			s.high = ranges[i].start
		} else {
			s.low = ranges[i].end
		}
		if p.scanned > 0 {
			s.started, s.reached = true, p.reached
			scanned += p.scanned
		}
		s.found = append(s.found, p.found...)
		// Matches are rare or offsets are missing, so read more at once.
		if s.window *= 2; read.full {
			s.window = min(s.window, maxFullWindow)
		}
		s.window = min(s.window, 10_000)
	}
	return scanned, nil
}

// Message reads one message in full. It returns nil if that offset holds none.
func (c *Client) Message(ctx context.Context, topic string, partition int32, offset int64) (*Message, error) {
	t, err := c.topicDetail(ctx, topic)
	if err != nil {
		return nil, err
	}
	p, ok := t.Partitions[partition]
	if !ok {
		return nil, kerr.UnknownTopicOrPartition
	}
	if p.Leader < 0 {
		return nil, kerr.LeaderNotAvailable
	}
	// Reading past the end would wait for new messages.
	end, err := c.adm.ListCommittedOffsets(ctx, topic)
	if last, ok := end.Lookup(topic, partition); !ok || last.Err != nil {
		return nil, cmp.Or(last.Err, err, error(kerr.LeaderNotAvailable))
	} else if offset < 0 || offset >= last.Offset {
		return nil, nil
	}
	var found *Message
	r := &fetchRange{partition: partition, leader: p.Leader, start: offset, end: offset + 1}
	r.visit = func(rec *kgo.Record) {
		found = c.decoder().message(ctx, rec, matcher{}, maxMessageBytes, maxMessageBytes)
	}
	return found, c.fetchRanges(ctx, topic, t.ID, []*fetchRange{r})
}

func toMessage(r *kgo.Record, maxBytes, maxHeader int) Message {
	m := Message{
		Partition: r.Partition, Offset: r.Offset, Time: r.Timestamp,
		Key: toData(r.Key, maxBytes), Value: toData(r.Value, maxBytes),
		Failure: toFailure(r.Headers),
	}
	for _, h := range r.Headers {
		m.Headers = append(m.Headers, Header{h.Key, toData(h.Value, maxHeader)})
	}
	return m
}

// toData copies at most maxBytes of b, without splitting a character.
func toData(b []byte, maxBytes int) Data {
	// No real text has a zero byte, but short Avro data is often valid UTF-8.
	d := Data{Text: utf8.Valid(b) && !bytes.ContainsRune(b, 0), Size: len(b)}
	cut := min(len(b), maxBytes)
	for d.Text && cut < len(b) && !utf8.RuneStart(b[cut]) {
		cut--
	}
	d.Bytes = bytes.Clone(b[:cut])
	return d
}
