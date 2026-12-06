package store

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"
)

func parseNonProfileRecordTarget(uri string) (collection string, ok bool) {
	if !strings.HasPrefix(uri, "at://") || strings.ContainsAny(uri, "#?") {
		return "", false
	}
	if strings.HasSuffix(uri, "/app.bsky.actor.profile/self") {
		return "", false
	}
	rest := uri[len("at://"):]
	parts := strings.Split(rest, "/")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return "", false
	}
	return parts[1], true
}

// TestListActiveTargetsModelProperty checks ListActiveTargets against an exact
// in-memory reference model across accounts (DID + profile/self), multiple
// record collections (posts, lists, feed generators, custom lexicons), version
// CIDs, out-of-order replays, removals, expirations, exact timestamp ties
// between accounts and records, target/collection filters, and pagination.
func TestListActiveTargetsModelProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		ctx := context.Background()
		db, err := Open(ctx, ":memory:")
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		const issuer = "did:plc:issuer"
		const val = "spam"
		if err := db.UpsertOrigins(ctx, []Origin{{DID: issuer}}); err != nil {
			t.Fatal(err)
		}

		accounts := []string{"did:plc:u1", "did:plc:u2", "did:plc:u3"}
		collections := []string{
			"app.bsky.feed.post",
			"app.bsky.graph.list",
			"app.bsky.feed.generator",
			"com.example.custom",
		}
		cids := []string{"", "bafy1", "bafy2"}
		base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

		var allEvents []Event
		seenCanon := map[string]bool{}
		relaySeq := int64(1)
		originSeq := int64(1)

		steps := rapid.IntRange(12, 45).Draw(t, "steps")
		for range steps {
			acct := rapid.SampledFrom(accounts).Draw(t, "acct")
			kind := rapid.IntRange(0, 3).Draw(t, "kind")
			var uri, cid string
			switch kind {
			case 0:
				uri = acct
			case 1:
				uri = "at://" + acct + "/app.bsky.actor.profile/self"
			case 2:
				col := rapid.SampledFrom(collections).Draw(t, "col")
				rkey := rapid.SampledFrom([]string{"r1", "r2"}).Draw(t, "rkey")
				uri = "at://" + acct + "/" + col + "/" + rkey
				cid = rapid.SampledFrom(cids).Draw(t, "cid")
			case 3:
				// Malformed/fragment URI: must never be returned as a record target.
				uri = "at://" + acct + "/app.bsky.feed.post/r1#frag"
			}

			// Deliberately allow frequent timestamp ties between accounts and records.
			offsetSec := rapid.Int64Range(-10, 10).Draw(t, "offsetSec")
			nsec := rapid.SampledFrom([]int{0, 500000000}).Draw(t, "nsec")
			created := base.Add(time.Duration(offsetSec)*time.Second + time.Duration(nsec)*time.Nanosecond)
			sub := rapid.SampledFrom([]string{"", "5"}).Draw(t, "sub")
			createdKey := created.UTC().Format("2006-01-02T15:04:05.000000000") + sub
			negated := rapid.Bool().Draw(t, "negated")
			var exp *time.Time
			if !negated && rapid.Bool().Draw(t, "hasExpiry") {
				e := base.Add(time.Duration(rapid.Int64Range(-15, 15).Draw(t, "expOffset")) * time.Second)
				exp = &e
			}
			upSeq := rapid.Int64Range(1, 25).Draw(t, "upSeq")
			ev := Event{
				UpstreamSequence: upSeq,
				BatchPosition:    0,
				LabelerDID:       issuer,
				SubjectURI:       uri,
				SubjectCID:       cid,
				Value:            val,
				Negated:          negated,
				CreatedAt:        created,
				CreatedKey:       createdKey,
				ExpiresAt:        exp,
			}

			if rapid.Bool().Draw(t, "viaOrigin") {
				if _, _, err := db.ApplyOriginFrame(ctx, OriginFrame{
					DID: issuer, Seq: originSeq, ReceivedAt: base, Events: []Event{ev},
				}); err != nil {
					t.Fatal(err)
				}
				originSeq++
			} else {
				if err := db.ApplyFrame(ctx, Frame{
					Sequence: relaySeq, ReceivedAt: base, Events: []Event{ev},
				}); err != nil {
					t.Fatal(err)
				}
				relaySeq++
			}

			expStr := ""
			if exp != nil {
				expStr = encodeTime(*exp)
			}
			h := string(canonicalHash(issuer, uri, cid, val, negated, encodeTime(created), expStr))
			if !seenCanon[h] {
				seenCanon[h] = true
				allEvents = append(allEvents, ev)
			}
		}

		// Reference model: account state + per-(uri, cid) latest record event.
		acctModel := map[string]refAccountState{}
		type recKey struct{ uri, cid string }
		recModel := map[recKey]refTargetEvent{}
		for idx, ev := range allEvents {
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
			if acct, isProf, ok := parseAccountTarget(ev.SubjectURI); ok {
				st := acctModel[acct]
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
				acctModel[acct] = st
				continue
			}
			if _, ok := parseNonProfileRecordTarget(ev.SubjectURI); ok {
				rk := recKey{uri: ev.SubjectURI, cid: ev.SubjectCID}
				if prev, exists := recModel[rk]; !exists || targetNewer(te, prev) {
					recModel[rk] = te
				}
			}
		}

		now := base.Add(time.Duration(rapid.Int64Range(-10, 10).Draw(t, "nowOffset")) * time.Second)
		pageSize := rapid.IntRange(1, 4).Draw(t, "pageSize")

		filters := []struct {
			name    string
			incAcct bool
			incRec  bool
			cols    []string
		}{
			{"all", true, true, nil},
			{"accounts_only", true, false, nil},
			{"records_only", false, true, nil},
			{"posts_and_lists", false, true, []string{"app.bsky.feed.post", "app.bsky.graph.list"}},
			{"accounts_and_posts", true, true, []string{"app.bsky.feed.post"}},
			{"custom_only", false, true, []string{"com.example.custom"}},
		}

		for _, f := range filters {
			type wantKey struct{ subject, cid string }
			want := map[wantKey]time.Time{}
			if f.incAcct {
				for did, st := range acctModel {
					for _, target := range []struct {
						present bool
						event   refTargetEvent
					}{{st.hasDID, st.did}, {st.hasProf, st.prof}} {
						e := target.event
						if !target.present || e.negated || (e.expiresAt != nil && !e.expiresAt.After(now)) {
							continue
						}
						key := wantKey{subject: did}
						applied := time.Unix(e.sec, e.nsec).UTC()
						if applied.After(want[key]) {
							want[key] = applied
						}
					}
				}
			}
			if f.incRec {
				for rk, te := range recModel {
					if te.negated {
						continue
					}
					if te.expiresAt != nil && !te.expiresAt.UTC().After(now.UTC()) {
						continue
					}
					col, _ := parseNonProfileRecordTarget(rk.uri)
					if len(f.cols) > 0 && !slices.Contains(f.cols, col) {
						continue
					}
					want[wantKey{subject: rk.uri, cid: rk.cid}] = time.Unix(te.sec, te.nsec).UTC()
				}
			}

			var got []ActiveTarget
			var pos TargetPosition
			for {
				page, next, err := db.ListActiveTargets(ctx, TargetQuery{
					LabelerDID:      issuer,
					Value:           val,
					IncludeAccounts: f.incAcct,
					IncludeRecords:  f.incRec,
					Collections:     f.cols,
					Before:          pos,
					Limit:           pageSize,
					Now:             now,
				})
				if err != nil {
					t.Fatalf("filter %s: ListActiveTargets: %v", f.name, err)
				}
				got = append(got, page...)
				if next == nil {
					break
				}
				pos = *next
			}

			if len(got) != len(want) {
				t.Fatalf("filter %s: got %d (%+v), want %d (%+v)", f.name, len(got), got, len(want), want)
			}
			seen := map[wantKey]bool{}
			for i, item := range got {
				if i > 0 && item.LatestActivityAt.After(got[i-1].LatestActivityAt) {
					t.Fatalf("filter %s: out of order %+v after %+v", f.name, item, got[i-1])
				}
				k := wantKey{subject: item.Subject, cid: item.SubjectCID}
				if seen[k] {
					t.Fatalf("filter %s: duplicate target %+v", f.name, k)
				}
				seen[k] = true
				wt, ok := want[k]
				if !ok {
					t.Fatalf("filter %s: unexpected target %+v", f.name, item)
				}
				if !item.LatestActivityAt.Equal(wt) {
					t.Fatalf("filter %s: target %+v time = %v, want %v", f.name, k, item.LatestActivityAt, wt)
				}
			}
		}
	})
}

// TestListActiveTargetsQueryPlan verifies both branches of ListActiveTargets
// use their covering/partial indexes with no full table scans or temp sorts.
func TestListActiveTargetsQueryPlan(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, ":memory:")

	checkPlan := func(name, query string, wantIndexes []string, args ...any) {
		t.Helper()
		rows, err := db.db.QueryContext(ctx, "EXPLAIN QUERY PLAN "+query, args...)
		if err != nil {
			t.Fatalf("%s: EXPLAIN QUERY PLAN failed: %v", name, err)
		}
		defer rows.Close()
		var details []string
		for rows.Next() {
			var id, parent, notused int
			var detail string
			if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
				t.Fatal(err)
			}
			details = append(details, detail)
		}
		joined := strings.Join(details, " | ")
		for _, wantIndex := range wantIndexes {
			if !strings.Contains(joined, wantIndex) {
				t.Fatalf("%s: query plan %q does not use index %q", name, joined, wantIndex)
			}
		}
		if strings.Contains(joined, "USE TEMP B-TREE") {
			t.Fatalf("%s: query plan uses temp B-tree sort: %q", name, joined)
		}
		if strings.Contains(joined, "SCAN ") {
			t.Fatalf("%s: query plan performs a table scan: %q", name, joined)
		}
	}

	checkPlan("accounts_branch", activeAccountTargetQuery+
		" ORDER BY latest_sec DESC, latest_nsec DESC, latest_sub DESC, id DESC LIMIT 51",
		[]string{"account_label_did_applications", "account_label_profile_applications"}, 1, int64(1), 1000, 0)

	checkPlan("records_branch", `
		SELECT e.subject_uri, e.subject_cid, e.created_sec, e.created_nsec, e.created_sub, e.id
		FROM label_events e INDEXED BY label_events_record_applications
		WHERE e.labeler_id = ? AND e.value = ?
		  AND e.negated = 0
		  AND e.subject_uri GLOB 'at://*/*/*'
		  AND e.subject_uri NOT GLOB 'at://*/app.bsky.actor.profile/self'
		  AND e.subject_uri GLOB 'at://?*/?*/?*'
		  AND e.subject_uri NOT GLOB 'at://*/*/*/*'
		  AND instr(e.subject_uri, '#') = 0
		  AND instr(e.subject_uri, '?') = 0
		  AND NOT EXISTS (
		      SELECT 1 FROM deactivated_accounts d
		      WHERE d.did = substr(e.subject_uri, 6, instr(substr(e.subject_uri, 6), '/') - 1)
		  )
		  AND (e.expires_sec IS NULL OR e.expires_sec > ? OR (e.expires_sec = ? AND e.expires_nsec > ?))
		  AND NOT EXISTS (
		      SELECT 1 FROM label_events newer INDEXED BY label_events_subject_created
		      WHERE newer.subject_uri = e.subject_uri
		        AND newer.created_sec >= e.created_sec
		        AND newer.labeler_id = e.labeler_id
		        AND newer.value = e.value
		        AND newer.subject_cid = e.subject_cid
		        AND (newer.created_sec, newer.created_nsec, newer.created_sub, newer.upstream_sequence, newer.batch_position, newer.id)
		          > (e.created_sec, e.created_nsec, e.created_sub, e.upstream_sequence, e.batch_position, e.id)
		  )
		ORDER BY e.created_sec DESC, e.created_nsec DESC, e.created_sub DESC, e.id DESC
		LIMIT 51`,
		[]string{"label_events_record_applications", "label_events_subject_created"}, 1, "spam", 1000, 1000, 0)
}

func TestActiveTargetsAfterDIDRemovalChecksProfileVersion(t *testing.T) {
	ctx := context.Background()
	db, err := Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const did = "did:plc:recipient"
	const profile = "at://" + did + "/app.bsky.actor.profile/self"
	const issuer = "did:plc:labeler"
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	query := TargetQuery{LabelerDID: issuer, Value: "harassment", Now: now}
	apply := func(seq int64, subject, cid string, removed bool) {
		t.Helper()
		event := Event{LabelerDID: issuer, SubjectURI: subject, SubjectCID: cid, Value: query.Value,
			CreatedAt: now.Add(time.Duration(seq) * time.Millisecond), Negated: removed}
		if err := db.ApplyFrame(ctx, Frame{Sequence: seq, ReceivedAt: now, Events: []Event{event}}); err != nil {
			t.Fatal(err)
		}
	}
	check := func(applicationSeq int64) {
		t.Helper()
		items, _, err := db.ListActiveTargets(ctx, query)
		if err != nil {
			t.Fatal(err)
		}
		if applicationSeq == 0 {
			if len(items) != 0 {
				t.Fatalf("unexpected active targets: %v", items)
			}
			return
		}
		wantTime := now.Add(time.Duration(applicationSeq) * time.Millisecond)
		if len(items) != 1 || items[0].Subject != did || !items[0].LatestActivityAt.Equal(wantTime) {
			t.Fatalf("want application at %s, got %v", wantTime, items)
		}
	}
	enrich := func(cid string) {
		t.Helper()
		if err := db.SaveRecordLookups(ctx, []RecordLookupResult{{URI: profile, Status: RecordLookupLive, CID: cid, Next: now}}); err != nil {
			t.Fatal(err)
		}
	}
	apply(1, profile, "original", false)
	apply(2, did, "", false)
	check(2)
	apply(3, did, "", true)
	check(0)
	enrich("original")
	check(1)
	enrich("replacement")
	check(0)
	apply(4, profile, "", false)
	check(4)
}
