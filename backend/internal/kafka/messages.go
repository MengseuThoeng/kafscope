package kafka

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"slices"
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
)

type Message struct {
	Partition int32
	Offset    int64
	Time      time.Time
	Key       Data
	Value     Data
	Headers   []Header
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
	Limit  int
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
	search := bytes.ToLower([]byte(q.Search))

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
			n, err := c.advance(scanCtx, topic, id, behind, newest, search, MaxScan-out.Scanned)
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
	if q.Search != "" {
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

// advance reads the next part of each scan, at most budget messages in total,
// and returns how many it read. After an error the scans are unchanged.
func (c *Client) advance(ctx context.Context, topic string, id kadm.TopicID, scans []*scan, newest bool, search []byte, budget int) (int, error) {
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
			if matches(rec, search) {
				p.found = append(p.found, toMessage(rec, previewBytes, previewHeader))
			}
		}
		ranges[i] = r
	}
	if err := c.fetchRanges(ctx, topic, id, ranges); err != nil {
		return 0, err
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
		s.window = min(s.window*2, 10_000)
	}
	return scanned, nil
}

// matches expects search in lower case.
func matches(r *kgo.Record, search []byte) bool {
	if len(search) == 0 {
		return true
	}
	has := func(b []byte) bool { return bytes.Contains(bytes.ToLower(b), search) }
	return has(r.Key) || has(r.Value) || slices.ContainsFunc(r.Headers, func(h kgo.RecordHeader) bool {
		return has([]byte(h.Key)) || has(h.Value)
	})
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
		m := toMessage(rec, maxMessageBytes, maxMessageBytes)
		found = &m
	}
	return found, c.fetchRanges(ctx, topic, t.ID, []*fetchRange{r})
}

func toMessage(r *kgo.Record, maxBytes, maxHeader int) Message {
	m := Message{
		Partition: r.Partition, Offset: r.Offset, Time: r.Timestamp,
		Key: toData(r.Key, maxBytes), Value: toData(r.Value, maxBytes),
	}
	for _, h := range r.Headers {
		m.Headers = append(m.Headers, Header{h.Key, toData(h.Value, maxHeader)})
	}
	return m
}

// toData copies at most maxBytes of b, without splitting a character.
func toData(b []byte, maxBytes int) Data {
	d := Data{Text: utf8.Valid(b), Size: len(b)}
	cut := min(len(b), maxBytes)
	for d.Text && cut < len(b) && !utf8.RuneStart(b[cut]) {
		cut--
	}
	d.Bytes = bytes.Clone(b[:cut])
	return d
}
