package relay

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/bluesky-social/indigo/api/atproto"
	"github.com/coder/websocket"
	"github.com/fxamacker/cbor/v2"
)

var ErrInvalidFrame = errors.New("invalid relay frame")

type Labels struct {
	Gaps        []Gap
	Seq         int64
	UpstreamSeq int64
	Src         string
	Labels      []*atproto.LabelDefs_Label
	// RawLabels[i] is the exact CBOR encoding of Labels[i] as delivered.
	RawLabels [][]byte
	// Raw is the exact CBOR encoding of the whole batch body, for quarantine.
	Raw []byte
	// RejectReason, when non-empty, marks a batch that decoded far enough to
	// be sequenced but whose labels could not all be decoded; sinks reject it
	// for quarantine.
	RejectReason string
}

type Service struct {
	Gaps       []Gap
	Seq        int64
	Src        string
	Op         string
	Collection string
	Record     []byte
	// Raw is the exact CBOR encoding of the frame body, for quarantine.
	Raw []byte
	// RejectReason, when non-empty, marks a sequenced service frame whose
	// operation or record is not understood; sinks reject it for quarantine.
	RejectReason string
}

type streamHeader struct {
	Operation int    `cbor:"op"`
	Type      string `cbor:"t"`
}

type streamError struct {
	Code    string `cbor:"error"`
	Message string `cbor:"message"`
}

func (err *streamError) Error() string {
	return fmt.Sprintf("%s: %s", err.Code, err.Message)
}

type streamInfo struct {
	Name    string `cbor:"name"`
	Message string `cbor:"message"`
}

type sequencedFrame interface {
	sequence() int64
	apply(context.Context, Sink, []Gap) error
	raw() []byte
}

func (frame *Labels) sequence() int64 {
	return frame.Seq
}

func (frame *Labels) apply(ctx context.Context, sink Sink, gaps []Gap) error {
	frame.Gaps = gaps
	return sink.ApplyLabels(ctx, *frame)
}

func (frame *Labels) raw() []byte {
	return frame.Raw
}

func (frame *Service) sequence() int64 {
	return frame.Seq
}

func (frame *Service) apply(ctx context.Context, sink Sink, gaps []Gap) error {
	frame.Gaps = gaps
	return sink.ApplyService(ctx, *frame)
}

func (frame *Service) raw() []byte {
	return frame.Raw
}

const (
	relayBatchMaxFrames = 250
	relayBatchMaxEvents = 2000
)

func (client *Client) subscribe(ctx context.Context, cursor int64, floor int64, firstRun bool) (bool, error) {
	query := url.Values{"cursor": {strconv.FormatInt(cursor, 10)}}
	endpoint := client.endpoint("/xrpc/community.labeler.sync.subscribeLabelers", query)
	if endpoint.Scheme == "https" {
		endpoint.Scheme = "wss"
	} else {
		endpoint.Scheme = "ws"
	}
	dialContext, cancelDial := context.WithTimeout(ctx, 15*time.Second)
	connection, _, err := websocket.Dial(dialContext, endpoint.String(), &websocket.DialOptions{HTTPClient: client.http})
	cancelDial()
	if err != nil {
		return false, err
	}
	connection.SetReadLimit(16 << 20)

	var lastReadNano atomic.Int64
	lastReadNano.Store(time.Now().UnixNano())

	type relayRead struct {
		kind websocket.MessageType
		data []byte
		err  error
	}
	streamCtx, cancelStream := context.WithCancel(ctx)
	incoming := make(chan relayRead, 512)
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			kind, data, err := connection.Read(streamCtx)
			if err == nil {
				lastReadNano.Store(time.Now().UnixNano())
			}
			select {
			case incoming <- relayRead{kind: kind, data: data, err: err}:
			case <-streamCtx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()

	pingDone := make(chan struct{})
	go func() {
		defer close(pingDone)
		for wait(streamCtx, time.Minute) {
			// Skip pings while frames are actively arriving: some relays or
			// proxies do not answer client WebSocket pings on busy streams.
			if time.Since(time.Unix(0, lastReadNano.Load())) < time.Minute {
				continue
			}
			timeout, cancel := context.WithTimeout(streamCtx, 15*time.Second)
			err := connection.Ping(timeout)
			cancel()
			if err != nil {
				if time.Since(time.Unix(0, lastReadNano.Load())) < time.Minute {
					continue
				}
				connection.CloseNow()
				return
			}
		}
	}()
	defer func() {
		cancelStream()
		connection.CloseNow()
		<-pingDone
		<-readerDone
	}()

	batchSink, supportsBatch := client.sink.(BatchSink)
	var advanced, retentionExpired bool
	unknownSeen := make(map[string]bool)

	type pendingEntry struct {
		labels Labels
		gaps   []Gap
	}
	var pending []pendingEntry
	pendingEvents := 0

	applyOne := func(frame sequencedFrame, gaps []Gap) error {
		sequence := frame.sequence()
		if err := frame.apply(ctx, client.sink, gaps); err != nil {
			var rejected *RejectedFrame
			if errors.As(err, &rejected) {
				// Deterministically malformed: quarantine the raw frame
				// atomically with the cursor and gaps, then continue.
				if err := client.sink.Quarantine(ctx, Quarantined{
					Seq: sequence, Raw: frame.raw(), Reason: rejected.Reason, Gaps: gaps,
				}); err != nil {
					return fmt.Errorf("quarantine relay frame %d: %w", sequence, err)
				}
				client.logger.WarnContext(ctx, "quarantined malformed relay frame",
					"seq", sequence, "reason", rejected.Reason)
				cursor, advanced = sequence, true
				return nil
			}
			return fmt.Errorf("ingest relay frame %d: %w", sequence, err)
		}
		cursor, advanced = sequence, true
		return nil
	}

	flushPending := func() error {
		if len(pending) == 0 {
			return nil
		}
		batch := pending
		pending = nil
		pendingEvents = 0
		if len(batch) == 1 || !supportsBatch {
			for _, item := range batch {
				lbl := item.labels
				if err := applyOne(&lbl, item.gaps); err != nil {
					return err
				}
			}
			return nil
		}
		wire := make([]Labels, len(batch))
		for i, item := range batch {
			lbl := item.labels
			lbl.Gaps = item.gaps
			wire[i] = lbl
		}
		if err := batchSink.ApplyLabelsBatch(ctx, wire); err != nil {
			var rejected *RejectedFrame
			if errors.As(err, &rejected) {
				// Fall back to per-frame application so only the malformed
				// frame is quarantined and every valid sibling frame lands.
				for _, item := range batch {
					lbl := item.labels
					if err := applyOne(&lbl, item.gaps); err != nil {
						return err
					}
				}
				return nil
			}
			return fmt.Errorf("ingest relay batch ending at %d: %w", wire[len(wire)-1].Seq, err)
		}
		cursor, advanced = wire[len(wire)-1].Seq, true
		return nil
	}

	for {
		var msg relayRead
		if len(pending) > 0 {
			// Drain buffered backlog frames into one transaction without adding
			// any latency when caught up to live traffic.
			select {
			case msg = <-incoming:
			default:
				if err := flushPending(); err != nil {
					return advanced, err
				}
				continue
			}
		} else {
			select {
			case msg = <-incoming:
			case <-ctx.Done():
				return advanced, ctx.Err()
			}
		}
		if msg.err != nil {
			if err := flushPending(); err != nil {
				return advanced, err
			}
			return advanced, msg.err
		}
		if msg.kind != websocket.MessageBinary {
			if err := flushPending(); err != nil {
				return advanced, err
			}
			return advanced, fmt.Errorf("%w: expected binary WebSocket message", ErrInvalidFrame)
		}
		frame, info, unknown, err := decodeFrame(msg.data)
		if err != nil {
			if flushErr := flushPending(); flushErr != nil {
				return advanced, flushErr
			}
			var remote *streamError
			if !errors.As(err, &remote) {
				return advanced, fmt.Errorf("%w: %w", ErrInvalidFrame, err)
			}
			return advanced, err
		}
		// Unknown message types are relay extensions: log once per
		// connection and ignore them safely. The cursor advances past them
		// with the next frame that applies.
		if unknown != "" {
			if !unknownSeen[unknown] {
				unknownSeen[unknown] = true
				client.logger.WarnContext(ctx, "ignoring unknown relay message", "type", unknown)
			}
			continue
		}
		if info != nil {
			if err := flushPending(); err != nil {
				return advanced, err
			}
			client.logger.InfoContext(ctx, "relay stream notice", "name", info.Name, "message", info.Message)
			retentionExpired = retentionExpired || info.Name == outdatedCursor
			continue
		}
		sequence := frame.sequence()
		highWater := cursor
		if len(pending) > 0 {
			highWater = pending[len(pending)-1].labels.Seq
		}
		if sequence <= highWater {
			continue
		}
		var gaps []Gap
		if firstRun && cursor > 0 {
			// Distinguish history the relay no longer retains from retained
			// sequences the bounded bootstrap skipped on purpose.
			if floor > 1 {
				gaps = append(gaps, Gap{After: 0, Before: floor, Reason: preRetentionHistory})
			}
			if cursor >= floor {
				gaps = append(gaps, Gap{After: max(floor-1, 0), Before: cursor + 1, Reason: retainedButSkipped})
			}
		}
		if retentionExpired && sequence-highWater > 1 {
			gaps = append(gaps, Gap{After: highWater, Before: sequence, Reason: outdatedCursor})
		}
		firstRun, retentionExpired = false, false

		if labelsFrame, ok := frame.(*Labels); ok && supportsBatch && labelsFrame.RejectReason == "" {
			pending = append(pending, pendingEntry{labels: *labelsFrame, gaps: gaps})
			pendingEvents += len(labelsFrame.Labels)
			if len(pending) >= relayBatchMaxFrames || pendingEvents >= relayBatchMaxEvents {
				if err := flushPending(); err != nil {
					return advanced, err
				}
			}
			continue
		}
		if err := flushPending(); err != nil {
			return advanced, err
		}
		if err := applyOne(frame, gaps); err != nil {
			return advanced, err
		}
	}
}

// decodeFrame parses one relay message. A non-empty unknown return marks a
// structurally fine message of an unknown extension kind that the consumer
// must ignore safely.
func decodeFrame(data []byte) (sequencedFrame, *streamInfo, string, error) {
	var header streamHeader
	body, err := cbor.UnmarshalFirst(data, &header)
	if err != nil {
		return nil, nil, "", fmt.Errorf("decode relay frame header: %w", err)
	}

	if header.Operation == -1 {
		var frame streamError
		if err := cbor.Unmarshal(body, &frame); err != nil {
			return nil, nil, "", fmt.Errorf("decode relay error frame: %w", err)
		}
		return nil, nil, "", &frame
	}
	if header.Operation != 1 {
		return nil, nil, fmt.Sprintf("op %d", header.Operation), nil
	}

	switch header.Type {
	case "#labels":
		labels, err := decodeLabels(body)
		return labels, nil, "", err
	case "#service":
		service, err := decodeService(body)
		return service, nil, "", err
	case "#info":
		var info streamInfo
		if err := cbor.Unmarshal(body, &info); err != nil {
			return nil, nil, "", fmt.Errorf("decode relay info frame: %w", err)
		}
		return nil, &info, "", nil
	default:
		return nil, nil, header.Type, nil
	}
}

func decodeLabels(body []byte) (*Labels, error) {
	var wire struct {
		Seq         int64             `cbor:"seq"`
		UpstreamSeq *int64            `cbor:"upstreamSeq"`
		Src         string            `cbor:"src"`
		Labels      []cbor.RawMessage `cbor:"labels"`
	}
	if err := cbor.Unmarshal(body, &wire); err != nil {
		return nil, fmt.Errorf("decode relay label batch: %w", err)
	}
	if wire.Seq <= 0 || wire.UpstreamSeq == nil || wire.Src == "" || wire.Labels == nil {
		return nil, errors.New("relay label batch is missing a required field")
	}

	batch := Labels{
		Seq: wire.Seq, UpstreamSeq: *wire.UpstreamSeq, Src: wire.Src,
		Raw: bytes.Clone(body), RawLabels: make([][]byte, len(wire.Labels)),
		Labels: make([]*atproto.LabelDefs_Label, 0, len(wire.Labels)),
	}
	for i, raw := range wire.Labels {
		var label atproto.LabelDefs_Label
		if err := label.UnmarshalCBOR(bytes.NewReader(raw)); err != nil {
			// The batch is identified and sequenced but one label cannot be
			// decoded; the sink rejects the whole batch for quarantine.
			batch.RejectReason = fmt.Sprintf("UndecodableLabel: label %d in batch %d: %v", i, wire.Seq, err)
			batch.Labels = nil
			batch.RawLabels = nil
			return &batch, nil
		}
		batch.RawLabels[i] = raw
		batch.Labels = append(batch.Labels, &label)
	}
	return &batch, nil
}

func decodeService(body []byte) (*Service, error) {
	var wire struct {
		Seq        int64           `cbor:"seq"`
		Src        string          `cbor:"src"`
		Op         string          `cbor:"op"`
		Collection string          `cbor:"collection"`
		Record     cbor.RawMessage `cbor:"record"`
	}
	if err := cbor.Unmarshal(body, &wire); err != nil {
		return nil, fmt.Errorf("decode relay service frame: %w", err)
	}
	if wire.Seq <= 0 || wire.Src == "" {
		return nil, errors.New("relay service frame is missing a required field")
	}
	service := Service{Seq: wire.Seq, Src: wire.Src, Raw: bytes.Clone(body)}
	if wire.Collection == "" {
		wire.Collection = "app.bsky.labeler.service"
	}
	switch wire.Op {
	case "create", "update":
		if len(wire.Record) == 0 || wire.Record[0]>>5 != 5 {
			service.RejectReason = fmt.Sprintf(
				"MalformedServiceRecord: service frame %d op %q requires a CBOR map record", wire.Seq, wire.Op)
			return &service, nil
		}
		service.Op, service.Collection, service.Record = wire.Op, wire.Collection, wire.Record
	case "delete":
		service.Op, service.Collection = "delete", wire.Collection
	default:
		service.RejectReason = fmt.Sprintf("UnknownServiceOperation: service frame %d has unknown operation %q",
			wire.Seq, wire.Op)
	}
	return &service, nil
}
