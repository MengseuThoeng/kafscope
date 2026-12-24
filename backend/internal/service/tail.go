package service

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"

	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
)

// MaxTails is how many live tails may be open at once, over all clusters.
const MaxTails = 20

type TailQuery struct {
	Partition *int32
	Search    string
	Where     string
	// Cursor continues an earlier tail. It is the ID of its last event.
	Cursor string
}

// TailEvent is a batch with the cursor that continues after it.
type TailEvent struct {
	kafka.TailBatch
	Cursor string
}

// Tail follows new messages until ctx ends or send fails. It returns errors
// that happen before the first send as they are, so they can become a normal
// response. ready is true once send was called.
func (s *Messages) Tail(ctx context.Context, id, topic string, q TailQuery, send func(TailEvent) error) (ready bool, err error) {
	if len(q.Search) > maxSearch {
		return false, &Error{Code: CodeInvalid, Field: "search", Message: fmt.Sprintf("Use at most %d characters.", maxSearch)}
	}
	if q.Partition != nil && *q.Partition < 0 {
		return false, &Error{Code: CodeInvalid, Field: "partition", Message: "Use 0 or more."}
	}
	where, err := parseWhere(q.Where)
	if err != nil {
		return false, err
	}
	var positions map[int32]int64
	if q.Cursor != "" {
		raw, err := base64.RawURLEncoding.DecodeString(q.Cursor)
		if err != nil || json.Unmarshal(raw, &positions) != nil || positions == nil {
			return false, &Error{Code: CodeInvalid, Field: "cursor", Message: "This live tail can't continue. Start it again."}
		}
	}
	select {
	case s.tails <- struct{}{}:
		defer func() { <-s.tails }()
	default:
		return false, &Error{Code: CodeTooManyTails, Message: fmt.Sprintf("%d live tails are open already. Close some of them, then try again.", MaxTails)}
	}

	cl, c, err := s.conns.client(ctx, id)
	if err != nil {
		return false, err
	}
	err = cl.Tail(ctx, topic, kafka.TailQuery{Partition: q.Partition, Search: q.Search, Where: where, Positions: positions}, func(b kafka.TailBatch) error {
		ready = true
		return send(TailEvent{TailBatch: b, Cursor: encodeCursor(b.Positions)})
	})
	if ctx.Err() != nil {
		return ready, ctx.Err()
	}
	return ready, s.conns.explain(ctx, c, partitionError(topic, q.Partition, err))
}
