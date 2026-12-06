package store

import (
	"context"
	"database/sql"
	"io/fs"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/pressly/goose/v3"
	"pgregory.net/rapid"
)

type refTargetEvent struct {
	sec, nsec   int64
	sub         string
	upstreamSeq int64
	batchPos    int
	id          int64
	negated     bool
	expiresAt   *time.Time
}

func targetNewer(a, b refTargetEvent) bool {
	return compareTargetEvent(
		a.sec, a.nsec, a.sub, a.upstreamSeq, int64(a.batchPos), a.id,
		b.sec, b.nsec, b.sub, b.upstreamSeq, int64(b.batchPos), b.id,
	) > 0
}

type refAccountKey struct {
	labeler string
	value   string
	account string
}

type refAccountState struct {
	hasDID  bool
	did     refTargetEvent
	hasProf bool
	prof    refTargetEvent
}

func (st refAccountState) latest() (sec, nsec int64, sub string) {
	if !st.hasProf {
		return st.did.sec, st.did.nsec, st.did.sub
	}
	if !st.hasDID {
		return st.prof.sec, st.prof.nsec, st.prof.sub
	}
	if compareTargetEvent(st.did.sec, st.did.nsec, st.did.sub, 0, 0, 0,
		st.prof.sec, st.prof.nsec, st.prof.sub, 0, 0, 0) >= 0 {
		return st.did.sec, st.did.nsec, st.did.sub
	}
	return st.prof.sec, st.prof.nsec, st.prof.sub
}

func (st refAccountState) resolve(now time.Time) (status string, expiresAt *time.Time) {
	now = now.UTC()
	targetState := func(present bool, ev refTargetEvent) (active bool, permanent bool, exp *time.Time, removed bool) {
		if !present {
			return false, false, nil, false
		}
		if ev.negated {
			return false, false, nil, true
		}
		if ev.expiresAt == nil {
			return true, true, nil, false
		}
		e := ev.expiresAt.UTC()
		if e.After(now) {
			return true, false, &e, false
		}
		return false, false, &e, false
	}

	dAct, dPerm, dExp, dRem := targetState(st.hasDID, st.did)
	pAct, pPerm, pExp, pRem := targetState(st.hasProf, st.prof)

	if dAct || pAct {
		if dPerm || pPerm {
			return AccountLabelActive, nil
		}
		var maxExp *time.Time
		if dAct {
			maxExp = dExp
		}
		if pAct && (maxExp == nil || pExp.After(*maxExp)) {
			maxExp = pExp
		}
		return AccountLabelActive, maxExp
	}

	dExpired := st.hasDID && !dRem
	pExpired := st.hasProf && !pRem

	switch {
	case st.hasDID && !st.hasProf:
		if dExpired {
			return AccountLabelExpired, dExp
		}
		return AccountLabelRemoved, nil
	case !st.hasDID && st.hasProf:
		if pExpired {
			return AccountLabelExpired, pExp
		}
		return AccountLabelRemoved, nil
	case dExpired && pExpired:
		if dExp.After(*pExp) {
			return AccountLabelExpired, dExp
		}
		return AccountLabelExpired, pExp
	case !dExpired && !pExpired:
		return AccountLabelRemoved, nil
	default:
		if targetNewer(st.did, st.prof) {
			if dExpired {
				return AccountLabelExpired, dExp
			}
			return AccountLabelRemoved, nil
		}
		if pExpired {
			return AccountLabelExpired, pExp
		}
		return AccountLabelRemoved, nil
	}
}

// TestAccountLabelStateModelProperty verifies that account_label_state
// (maintained via eventWriter across relay and origin backfill) and
// ListLabeledAccounts match an exact in-memory reference model across
// out-of-order arrival, per-target removals and expirations, non-profile
// records, sub-nanosecond timestamps, activeOnly, reverse, and pagination.
func TestAccountLabelStateModelProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		ctx := context.Background()
		db, err := Open(ctx, ":memory:")
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		labelers := []string{"did:plc:lbl1", "did:plc:lbl2"}
		values := []string{"harassment", "spam"}
		accounts := []string{"did:plc:acct1", "did:plc:acct2", "did:plc:acct3", "did:plc:acct4"}
		for _, l := range labelers {
			if err := db.UpsertOrigins(ctx, []Origin{{DID: l}}); err != nil {
				t.Fatal(err)
			}
		}

		base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
		var allEvents []Event
		seenCanon := map[string]bool{}
		relaySeq := int64(1)
		originSeq := map[string]int64{}

		steps := rapid.IntRange(10, 45).Draw(t, "steps")
		for range steps {
			labeler := rapid.SampledFrom(labelers).Draw(t, "labeler")
			val := rapid.SampledFrom(values).Draw(t, "val")
			acct := rapid.SampledFrom(accounts).Draw(t, "acct")
			targetKind := rapid.IntRange(0, 4).Draw(t, "targetKind")
			var uri string
			switch targetKind {
			case 0:
				uri = acct
			case 1:
				uri = "at://" + acct + "/app.bsky.actor.profile/self"
			case 2:
				// Post record: must NOT enter account_label_state.
				uri = "at://" + acct + "/app.bsky.feed.post/post1"
			case 3:
				// Non-self profile rkey: must NOT enter account_label_state.
				uri = "at://" + acct + "/app.bsky.actor.profile/other"
			case 4:
				// List record: must NOT enter account_label_state.
				uri = "at://" + acct + "/app.bsky.graph.list/list1"
			}
			// Include out-of-order timestamps, ties, and negative timestamps.
			offsetSec := rapid.Int64Range(-100, 100).Draw(t, "offsetSec")
			nsec := rapid.SampledFrom([]int{0, 500000000}).Draw(t, "nsec")
			created := base.Add(time.Duration(offsetSec)*time.Second + time.Duration(nsec)*time.Nanosecond)
			sub := rapid.SampledFrom([]string{"", "1", "5"}).Draw(t, "sub")
			createdKey := created.UTC().Format("2006-01-02T15:04:05.000000000") + sub
			negated := rapid.Bool().Draw(t, "negated")
			var exp *time.Time
			if !negated && rapid.Bool().Draw(t, "hasExpiry") {
				e := base.Add(time.Duration(rapid.Int64Range(-50, 50).Draw(t, "expOffset")) * time.Second)
				exp = &e
			}
			upSeq := rapid.Int64Range(1, 30).Draw(t, "upSeq")
			ev := Event{
				UpstreamSequence: upSeq,
				BatchPosition:    0,
				LabelerDID:       labeler,
				SubjectURI:       uri,
				Value:            val,
				Negated:          negated,
				CreatedAt:        created,
				CreatedKey:       createdKey,
				ExpiresAt:        exp,
			}

			viaOrigin := rapid.Bool().Draw(t, "viaOrigin")
			if viaOrigin {
				originSeq[labeler]++
				if _, _, err := db.ApplyOriginFrame(ctx, OriginFrame{
					DID:        labeler,
					Seq:        originSeq[labeler],
					ReceivedAt: base,
					Events:     []Event{ev},
				}); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := db.ApplyFrame(ctx, Frame{
					Sequence:   relaySeq,
					ReceivedAt: base,
					Events:     []Event{ev},
				}); err != nil {
					t.Fatal(err)
				}
				relaySeq++
			}

			expStr := ""
			if exp != nil {
				expStr = encodeTime(*exp)
			}
			h := string(canonicalHash(labeler, uri, "", val, negated, encodeTime(created), expStr))
			if !seenCanon[h] {
				seenCanon[h] = true
				allEvents = append(allEvents, ev)
			}
		}

		// Build reference model from all non-duplicate events (matching DB row IDs).
		model := map[refAccountKey]refAccountState{}
		for idx, ev := range allEvents {
			acct, isProf, ok := parseAccountTarget(ev.SubjectURI)
			if !ok {
				continue
			}
			key := refAccountKey{labeler: ev.LabelerDID, value: ev.Value, account: acct}
			st := model[key]
			te := refTargetEvent{
				sec:         ev.CreatedAt.UTC().Unix(),
				nsec:        int64(ev.CreatedAt.UTC().Nanosecond()),
				sub:         extractSubNano(ev.CreatedKey),
				upstreamSeq: ev.UpstreamSequence,
				batchPos:    ev.BatchPosition,
				id:          int64(idx + 1),
				negated:     ev.Negated,
				expiresAt:   ev.ExpiresAt,
			}
			if isProf {
				if !st.hasProf || targetNewer(te, st.prof) {
					st.hasProf = true
					st.prof = te
				}
			} else {
				if !st.hasDID || targetNewer(te, st.did) {
					st.hasDID = true
					st.did = te
				}
			}
			model[key] = st
		}

		// Check queries across multiple query clocks, activeOnly, reverse, and page sizes.
		now := base.Add(time.Duration(rapid.Int64Range(-60, 60).Draw(t, "nowOffset")) * time.Second)
		pageSize := rapid.IntRange(1, 4).Draw(t, "pageSize")

		for _, labeler := range labelers {
			for _, val := range values {
				for _, activeOnly := range []bool{false, true} {
					for _, reverse := range []bool{false, true} {
						type wantRow struct {
							did       string
							sec, nsec int64
							sub       string
							status    string
							expiresAt *time.Time
						}
						var want []wantRow
						for key, st := range model {
							if key.labeler != labeler || key.value != val {
								continue
							}
							status, exp := st.resolve(now)
							if activeOnly && status != AccountLabelActive {
								continue
							}
							sec, nsec, sub := st.latest()
							want = append(want, wantRow{
								did: key.account, sec: sec, nsec: nsec, sub: sub,
								status: status, expiresAt: exp,
							})
						}

						var got []LabeledAccount
						var pos AccountPosition
						for {
							page, next, err := db.ListLabeledAccounts(ctx, AccountQuery{
								LabelerDID: labeler,
								Value:      val,
								ActiveOnly: activeOnly,
								Reverse:    reverse,
								Before:     pos,
								Limit:      pageSize,
								Now:        now,
							})
							if err != nil {
								t.Fatalf("ListLabeledAccounts: %v", err)
							}
							got = append(got, page...)
							if next == nil {
								break
							}
							pos = *next
						}

						if len(got) != len(want) {
							t.Fatalf("(%s,%s,active=%v,rev=%v): got %d (%+v), want %d (%+v)",
								labeler, val, activeOnly, reverse, len(got), got, len(want), want)
						}

						// Verify strict ordering of returned timestamps.
						for i := 1; i < len(got); i++ {
							a, b := got[i-1], got[i]
							cmp := compareTargetEvent(
								a.LatestActivityAt.Unix(), int64(a.LatestActivityAt.Nanosecond()), a.LatestSub, 0, 0, a.ID,
								b.LatestActivityAt.Unix(), int64(b.LatestActivityAt.Nanosecond()), b.LatestSub, 0, 0, b.ID,
							)
							if (!reverse && cmp <= 0) || (reverse && cmp >= 0) {
								t.Fatalf("out of order (rev=%v): %+v before %+v", reverse, a, b)
							}
						}

						// Verify exact per-account metadata match.
						byDID := map[string]LabeledAccount{}
						for _, g := range got {
							if _, dup := byDID[g.DID]; dup {
								t.Fatalf("duplicate account %s in result", g.DID)
							}
							byDID[g.DID] = g
						}
						for _, w := range want {
							g, ok := byDID[w.did]
							if !ok {
								t.Fatalf("missing account %s", w.did)
							}
							if g.Status != w.status {
								t.Fatalf("account %s status = %q, want %q", w.did, g.Status, w.status)
							}
							if g.LatestActivityAt.Unix() != w.sec || int64(g.LatestActivityAt.Nanosecond()) != w.nsec || g.LatestSub != w.sub {
								t.Fatalf("account %s latest = (%v,%q), want (%d,%d,%q)",
									w.did, g.LatestActivityAt, g.LatestSub, w.sec, w.nsec, w.sub)
							}
							if (g.ExpiresAt == nil) != (w.expiresAt == nil) ||
								(g.ExpiresAt != nil && !g.ExpiresAt.Equal(*w.expiresAt)) {
								t.Fatalf("account %s expiresAt = %v, want %v", w.did, g.ExpiresAt, w.expiresAt)
							}
						}
					}
				}
			}
		}
	})
}

// TestAccountLabelStateUpgradeFromV7 verifies migration 8 populates
// account_label_state from existing v7 history, resolving removals and
// expirations per target before combining DID and profile targets.
func TestAccountLabelStateUpgradeFromV7(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "upgrade_v8.db")

	registerSQLiteFuncs()
	rawDB, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	migrations, err := fs.Sub(migrationFiles, "migrations")
	if err != nil {
		t.Fatal(err)
	}
	provider, err := goose.NewProvider(goose.DialectSQLite3, rawDB, migrations)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.UpTo(ctx, 7); err != nil {
		t.Fatal(err)
	}

	if _, err := rawDB.ExecContext(ctx, `INSERT INTO labeler_ids (id, did) VALUES (1, 'did:plc:northsky')`); err != nil {
		t.Fatal(err)
	}
	t0 := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	insertV7 := func(seq int64, uri, val string, neg int, created time.Time, exp *time.Time) {
		t.Helper()
		var expSec any
		var expNsec int64
		expStr := ""
		if exp != nil {
			expSec = exp.UTC().Unix()
			expNsec = int64(exp.UTC().Nanosecond())
			expStr = encodeTime(*exp)
		}
		hash := canonicalHash("did:plc:northsky", uri, "", val, neg != 0, encodeTime(created), expStr)
		if _, err := rawDB.ExecContext(ctx, `
			INSERT INTO label_events (
				sequence, upstream_sequence, batch_position, labeler_id,
				subject_uri, subject_cid, value, negated,
				created_sec, created_nsec, created_sub,
				expires_sec, expires_nsec,
				received_sec, received_nsec, via, canonical_hash
			) VALUES (?, ?, 0, 1, ?, '', ?, ?, ?, ?, '', ?, ?, ?, 0, 0, ?)`,
			seq, seq, uri, val, neg,
			created.UTC().Unix(), created.UTC().Nanosecond(),
			expSec, expNsec, t0.Unix(), hash); err != nil {
			t.Fatal(err)
		}
	}

	// Account 1: DID active permanently, profile applied then removed -> MUST STAY ACTIVE.
	insertV7(1, "did:plc:a1", "harassment", 0, t0.Add(1*time.Minute), nil)
	insertV7(2, "at://did:plc:a1/app.bsky.actor.profile/self", "harassment", 0, t0.Add(2*time.Minute), nil)
	insertV7(3, "at://did:plc:a1/app.bsky.actor.profile/self", "harassment", 1, t0.Add(3*time.Minute), nil)

	// Account 2: DID applied then removed (inserted out-of-order!) -> REMOVED.
	insertV7(4, "did:plc:a2", "harassment", 1, t0.Add(5*time.Minute), nil)
	insertV7(5, "did:plc:a2", "harassment", 0, t0.Add(4*time.Minute), nil)

	// Account 3: DID expired at t0+10m, profile expires at t0+20m -> active at t0+15m, expired at t0+25m.
	e10 := t0.Add(10 * time.Minute)
	e20 := t0.Add(20 * time.Minute)
	insertV7(6, "did:plc:a3", "harassment", 0, t0.Add(6*time.Minute), &e10)
	insertV7(7, "at://did:plc:a3/app.bsky.actor.profile/self", "harassment", 0, t0.Add(7*time.Minute), &e20)

	// Account 4: Post label only -> MUST NOT APPEAR.
	insertV7(8, "at://did:plc:a4/app.bsky.feed.post/xyz", "harassment", 0, t0.Add(8*time.Minute), nil)

	if err := rawDB.Close(); err != nil {
		t.Fatal(err)
	}

	upgraded := openTestStore(t, path)

	// Ever labeled at t0+15m: a3 (active, expires e20), a2 (removed), a1 (active, permanent).
	ever, next, err := upgraded.ListLabeledAccounts(ctx, AccountQuery{
		LabelerDID: "did:plc:northsky", Value: "harassment", Now: t0.Add(15 * time.Minute),
	})
	if err != nil || next != nil {
		t.Fatalf("ever = %+v, next=%v, err=%v", ever, next, err)
	}
	gotDIDs := []string{}
	for _, a := range ever {
		gotDIDs = append(gotDIDs, a.DID+":"+a.Status)
	}
	wantDIDs := []string{"did:plc:a3:active", "did:plc:a2:removed", "did:plc:a1:active"}
	if !slices.Equal(gotDIDs, wantDIDs) {
		t.Fatalf("ever @ +15m = %v, want %v", gotDIDs, wantDIDs)
	}
	if ever[0].ExpiresAt == nil || !ever[0].ExpiresAt.Equal(e20) || ever[2].ExpiresAt != nil {
		t.Fatalf("ever expiresAt = (%v, %v), want (%v, nil)", ever[0].ExpiresAt, ever[2].ExpiresAt, e20)
	}
	if !ever[2].LatestActivityAt.Equal(t0.Add(3 * time.Minute)) {
		t.Fatalf("a1 latestActivityAt = %v, want %v", ever[2].LatestActivityAt, t0.Add(3*time.Minute))
	}

	// Active only at t0+25m: a3 has expired, only a1 remains active.
	active, _, err := upgraded.ListLabeledAccounts(ctx, AccountQuery{
		LabelerDID: "did:plc:northsky", Value: "harassment", ActiveOnly: true, Now: t0.Add(25 * time.Minute),
	})
	if err != nil || len(active) != 1 || active[0].DID != "did:plc:a1" {
		t.Fatalf("active @ +25m = %+v, err=%v", active, err)
	}

	// Ever labeled at t0+25m: a3 is now expired with ExpiresAt == e20.
	everLater, _, err := upgraded.ListLabeledAccounts(ctx, AccountQuery{
		LabelerDID: "did:plc:northsky", Value: "harassment", Now: t0.Add(25 * time.Minute),
	})
	if err != nil || len(everLater) != 3 || everLater[0].Status != AccountLabelExpired || everLater[0].ExpiresAt == nil || !everLater[0].ExpiresAt.Equal(e20) {
		t.Fatalf("ever @ +25m = %+v, err=%v", everLater, err)
	}
}
