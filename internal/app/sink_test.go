package app

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/bluesky-social/indigo/api/atproto"

	"labelview/internal/relay"
	"labelview/internal/store"
)

type recordedGap struct {
	did       string
	afterSeq  int64
	beforeSeq int64
}

type fakeGapEnqueuer struct {
	gaps []recordedGap
}

func (f *fakeGapEnqueuer) EnqueueUpstreamGap(did string, afterSeq, beforeSeq int64) {
	f.gaps = append(f.gaps, recordedGap{did: did, afterSeq: afterSeq, beforeSeq: beforeSeq})
}

func TestSinkDetectsUpstreamSequenceGaps(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "sink.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	enqueuer := &fakeGapEnqueuer{}
	s := sink{
		store:     db,
		upstream:  newUpstreamTracker(),
		gapRepair: enqueuer,
	}

	lbl := func(seq, upSeq int64, uri string) relay.Labels {
		return relay.Labels{
			Seq:         seq,
			UpstreamSeq: upSeq,
			Src:         "did:plc:ar7c4by46qjdydhdevvrndac",
			Labels: []*atproto.LabelDefs_Label{{
				Src: "did:plc:ar7c4by46qjdydhdevvrndac",
				Uri: uri,
				Val: "porn",
				Cts: "2026-12-02T05:44:00Z",
			}},
			RawLabels: [][]byte{{}},
		}
	}

	// Monotonic frames: no gap. Then jump from 47118934 -> 47118936: 1 gap.
	// Then an out-of-order replay (47118935) and contiguous 47118937: no extra gap.
	if err := s.ApplyLabelsBatch(ctx, []relay.Labels{
		lbl(100, 47118933, "did:plc:u1"),
		lbl(101, 47118934, "did:plc:u2"),
		lbl(102, 47118936, "did:plc:u3"),
		lbl(103, 47118935, "did:plc:u4"),
		lbl(104, 47118937, "did:plc:u5"),
	}); err != nil {
		t.Fatal(err)
	}
	if len(enqueuer.gaps) != 1 {
		t.Fatalf("recorded gaps = %+v, want 1", enqueuer.gaps)
	}
	got := enqueuer.gaps[0]
	if got.did != "did:plc:ar7c4by46qjdydhdevvrndac" || got.afterSeq != 47118934 || got.beforeSeq != 47118936 {
		t.Fatalf("recorded gap = %+v, want (ar7c..., 47118934, 47118936)", got)
	}

	// Single-frame ApplyLabels also detects gaps.
	if err := s.ApplyLabels(ctx, lbl(105, 47118940, "did:plc:u6")); err != nil {
		t.Fatal(err)
	}
	if len(enqueuer.gaps) != 2 || enqueuer.gaps[1].afterSeq != 47118937 || enqueuer.gaps[1].beforeSeq != 47118940 {
		t.Fatalf("recorded gaps after ApplyLabels = %+v", enqueuer.gaps)
	}
}
