package labelutil_test

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/api/atproto"
	"pgregory.net/rapid"

	"labelview/internal/labelutil"
)

func genRFC3339(t *rapid.T, label string) (string, time.Time) {
	year := rapid.IntRange(1970, 2100).Draw(t, label+".year")
	month := rapid.IntRange(1, 12).Draw(t, label+".month")
	day := rapid.IntRange(1, 28).Draw(t, label+".day")
	hour := rapid.IntRange(0, 23).Draw(t, label+".hour")
	minute := rapid.IntRange(0, 59).Draw(t, label+".minute")
	second := rapid.IntRange(0, 59).Draw(t, label+".second")

	fracLen := rapid.OneOf(
		rapid.Just(0),
		rapid.IntRange(1, 9),
		rapid.IntRange(10, 15),
	).Draw(t, label+".fracLen")
	var fracBuilder strings.Builder
	for i := range fracLen {
		d := rapid.IntRange(0, 9).Draw(t, fmt.Sprintf("%s.d%d", label, i))
		fracBuilder.WriteByte(byte('0' + d))
	}
	frac := fracBuilder.String()

	offsetMinutes := 0
	tz := "Z"
	if rapid.Bool().Draw(t, label+".useOffset") {
		offsetMinutes = rapid.IntRange(-23*60-59, 23*60+59).Draw(t, label+".offsetMin")
		sign := "+"
		absMin := offsetMinutes
		if absMin < 0 {
			sign = "-"
			absMin = -absMin
		}
		tz = fmt.Sprintf("%s%02d:%02d", sign, absMin/60, absMin%60)
	}

	loc := time.FixedZone("gen", offsetMinutes*60)
	var nsec int
	if frac != "" {
		padded := frac
		if len(padded) > 9 {
			padded = padded[:9]
		}
		for len(padded) < 9 {
			padded += "0"
		}
		for i := range 9 {
			nsec = nsec*10 + int(padded[i]-'0')
		}
	}
	want := time.Date(year, time.Month(month), day, hour, minute, second, nsec, loc).UTC()
	raw := fmt.Sprintf("%04d-%02d-%02dT%02d:%02d:%02d", year, month, day, hour, minute, second)
	if frac != "" {
		raw += "." + frac
	}
	raw += tz
	return raw, want
}

func TestParseTimestampProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		raw, want := genRFC3339(t, "ts")
		got, err := labelutil.ParseTimestamp(raw)
		if err != nil {
			t.Fatalf("ParseTimestamp(%q): %v", raw, err)
		}
		if got.Location() != time.UTC || !got.Equal(want) {
			t.Fatalf("ParseTimestamp(%q) = %v, want %v", raw, got, want)
		}
	})
}

func TestConvertContractProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		originDID := rapid.SampledFrom([]string{"did:plc:alpha", "did:plc:beta", "did:web:example.com"}).Draw(t, "originDID")
		labelSrc := originDID
		if rapid.Bool().Draw(t, "mismatchSrc") {
			labelSrc = "did:plc:impostor"
		}
		uri := rapid.SampledFrom([]string{"", "did:plc:subj", "at://did:plc:subj/app.bsky.feed.post/1"}).Draw(t, "uri")
		val := rapid.SampledFrom([]string{"", "spam", "nsfw", "!hide"}).Draw(t, "val")
		cts, _ := genRFC3339(t, "cts")
		badCts := rapid.Bool().Draw(t, "badCts")
		if badCts {
			cts = rapid.SampledFrom([]string{"", "not-a-time", "2026-13-01T00:00:00Z", "2026-11-28T03:00:00.Z"}).Draw(t, "badCtsVal")
		}
		var exp *string
		badExp := false
		if rapid.Bool().Draw(t, "hasExp") {
			s, _ := genRFC3339(t, "exp")
			if rapid.Bool().Draw(t, "badExp") {
				badExp = true
				s = rapid.SampledFrom([]string{"never", "2026-01-01"}).Draw(t, "badExpVal")
			}
			exp = &s
		}
		var neg *bool
		if rapid.Bool().Draw(t, "hasNeg") {
			b := rapid.Bool().Draw(t, "negVal")
			neg = &b
		}
		var cid *string
		if rapid.Bool().Draw(t, "hasCid") {
			c := "bafyreig"
			cid = &c
		}
		sig := rapid.SliceOfN(rapid.Byte(), 0, 8).Draw(t, "sig")
		raw := rapid.SliceOfN(rapid.Byte(), 0, 16).Draw(t, "raw")
		pos := rapid.IntRange(0, 100).Draw(t, "pos")
		seq := rapid.Int64Range(1, 1_000_000).Draw(t, "seq")

		lbl := &atproto.LabelDefs_Label{
			Src: labelSrc, Uri: uri, Cid: cid, Val: val, Neg: neg,
			Cts: cts, Exp: exp, Sig: sig,
		}
		event, reason := labelutil.Convert(originDID, pos, seq, lbl, raw)

		shouldReject := labelSrc != originDID || uri == "" || val == "" || badCts || badExp
		if shouldReject {
			if reason == "" {
				t.Fatalf("expected rejection for label %+v (origin=%q), got accepted event %+v", lbl, originDID, event)
			}
			return
		}
		if reason != "" {
			t.Fatalf("unexpected rejection %q for valid label %+v", reason, lbl)
		}
		if event.LabelerDID != originDID || event.SubjectURI != uri || event.Value != val ||
			event.BatchPosition != pos || event.UpstreamSequence != seq ||
			event.Negated != (neg != nil && *neg) ||
			!bytes.Equal(event.Signature, sig) || !bytes.Equal(event.RawCBOR, raw) ||
			(exp != nil) != (event.ExpiresAt != nil) {
			t.Fatalf("converted event lost fields: got %+v from %+v", event, lbl)
		}
	})
}

func FuzzParseTimestamp(f *testing.F) {
	seeds := []string{
		"",
		"2026-11-28T03:00:00Z",
		"2026-11-28T03:00:00.1234567895Z",
		"2026-11-28T03:00:00.000000000000000000000000000000Z",
		"2026-11-28T03:00:00+05:30",
		"2026-11-28T03:00:00.Z",
		"2026-11-28T03:00:00.123-04:00",
		"2026-11-28T03:00:00." + strings.Repeat("9", 64) + "Z",
	}
	for _, s := range seeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, input string) {
		instant, err := labelutil.ParseTimestamp(input)
		if err != nil {
			return
		}
		if instant.Location() != time.UTC {
			t.Fatalf("instant not UTC: %v", instant)
		}
	})
}
