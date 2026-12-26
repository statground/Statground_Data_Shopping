package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"slices"
	"syscall"
	"time"
)

// This adapter has no remote transport. Its directory, clock and mock delivery
// target belong to the fixture owner. It cannot authorize a ClickHouse writer.
const rehearsalTable = "Fixture.shopping_observations"

var shoppingKST = time.FixedZone("KST", 9*3600)
var errFixtureBlocked = errors.New("shopping fixture blocked")

type rehearsalInput struct {
	Schema string          `json:"schema"`
	Job    string          `json:"job"`
	Mode   string          `json:"mode"`
	Slot   time.Time       `json:"slot"`
	Malls  []mallFact      `json:"malls"`
	Offers []shoppingOffer `json:"offers"`
}
type rehearsalReceipt struct {
	Schema     string    `json:"schema"`
	Job        string    `json:"job"`
	Mode       string    `json:"mode"`
	Slot       time.Time `json:"slot"`
	Run        string    `json:"run_id"`
	Digest     string    `json:"input_sha256"`
	Raw        bool      `json:"raw_received"`
	Outbox     bool      `json:"outbox"`
	Load       bool      `json:"load_attempted"`
	Verified   bool      `json:"load_verified"`
	Aggregated bool      `json:"aggregated"`
	Public     bool      `json:"public"`
	Count      int       `json:"rows"`
	Duplicates int       `json:"duplicates"`
	Matches    int       `json:"matches"`
	Uncertain  int       `json:"uncertain"`
	Reason     string    `json:"reason"`
	Token      string    `json:"batch_sha256"`
	Readback   string    `json:"readback_sha256"`
	Observed   time.Time `json:"observed_at"`
}
type rehearsalState struct {
	Prices   map[string]priceSummary
	Receipt  rehearsalReceipt
	Input    json.RawMessage
	Rows     string
	Attempts int
	Calls    []time.Time
}

func (in rehearsalInput) validSlot() bool {
	t := in.Slot.In(shoppingKST)
	if t.Second() != 0 || t.Nanosecond() != 0 {
		return false
	}
	switch in.Job {
	case "adpick.catalog":
		return in.Mode == "catalog" && t.Hour() == 11 && t.Minute() == 25
	case "gmarket.enrich":
		return in.Mode == "crawl" && t.Hour()%6 == 3 && t.Minute() == 10 || in.Mode == "detail" && t.Hour() == 4 && t.Minute() == 40
	}
	return false
}

// The same schedule and budget apply to every actor. Reserve attempts before
// simulated work, including failures. Do not turn misses into additional calls.
func reserveSearch(calls []time.Time, now time.Time) error {
	day, minute := 0, 0
	for _, t := range calls {
		if t.After(now) {
			return errFixtureBlocked
		}
		if now.Sub(t) < time.Minute {
			minute++
		}
		if t.In(shoppingKST).YearDay() == now.In(shoppingKST).YearDay() && t.In(shoppingKST).Year() == now.In(shoppingKST).Year() {
			day++
		}
	}
	if minute >= 10 || day >= len(defaultAdpickQueries) || len(calls) > adpickMaximumRequests {
		return errFixtureBlocked
	}
	return nil
}

type fixtureLease struct {
	root  *os.Root
	fence string
	until time.Time
	ctx   context.Context
}

func (l fixtureLease) read(name string, limit int64) ([]byte, error) {
	f, err := l.root.OpenFile(name, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > limit {
		return nil, errFixtureBlocked
	}
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || int64(len(data)) > limit {
		return nil, errFixtureBlocked
	}
	return data, nil
}

func (l fixtureLease) valid() bool {
	b, err := l.read("epoch", 36)
	return err == nil && string(b) == l.fence && l.ctx.Err() == nil && time.Now().Before(l.until)
}
func (l fixtureLease) write(name string, data []byte) error {
	if !l.valid() {
		return errFixtureBlocked
	}
	return atomicFixture(l.root, name, data)
}

func atomicFixture(root *os.Root, name string, data []byte) error {
	tmp := NewUUIDv7() + ".tmp"
	file, err := root.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, err = file.Write(data)
	if err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if err != nil || closeErr != nil {
		return errFixtureBlocked
	}
	if err = root.Rename(tmp, name); err != nil {
		return err
	}
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

// All processes on this isolated target serialize acquisition, fence checks and
// mutation under the same resource lock. A live adapter would need target-side
// fencing against every writer, including Actions and replay.
func withFixtureLease(ctx context.Context, dir string, fn func(fixtureLease) error) error {
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return errFixtureBlocked
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return errFixtureBlocked
	}
	defer root.Close()
	file, err := root.OpenFile("shopping-writer.lock", os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return errFixtureBlocked
	}
	defer file.Close()
	if syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		return errFixtureBlocked
	}
	lease := fixtureLease{root, NewUUIDv7(), time.Now().Add(15 * time.Second), ctx}
	if atomicFixture(root, "epoch", []byte(lease.fence)) != nil {
		return errFixtureBlocked
	}
	return fn(lease)
}

func prepareFixture(in rehearsalInput, now time.Time) (rehearsalState, error) {
	var state rehearsalState
	if in.Schema != "shopping.fixture.v1" || !in.validSlot() || len(in.Offers) == 0 || len(in.Offers) > maxRawOutboxRows || len(in.Malls) > adpickMaximumDirectoryMalls {
		return state, errShoppingInput
	}
	policies := map[string]mallFact{}
	for _, m := range in.Malls {
		if !fixtureDomain.MatchString(m.Domain) || m.Evidence != "fixture" || m.At.IsZero() || policies[m.Code].Code != "" || m.route(now) == "" {
			return state, errFixtureBlocked
		}
		policies[m.Code] = m
	}
	run := NewUUIDv7()
	seen := map[string]bool{}
	rows := make([]clickHouseRawRow, 0, len(in.Offers))
	for _, o := range in.Offers {
		if (in.Job == "gmarket.enrich") != (o.Provider == "gmarket") {
			return state, errShoppingInput
		}
		row, err := normalizeShopping(o, policies[o.Mall], run, now)
		if err != nil {
			return state, err
		}
		// Exclude non-licensed data from the durable fixture, even in rehearsal.
		if row.Description != o.Description || row.ImageURL != o.ImageURL || row.Public {
			return state, errFixtureBlocked
		}
		key := shoppingDigest(row.Key, row.Observed.UTC(), row.Price, row.NormalPrice, row.Sale, row.Stock, tradeID(o))
		if seen[key] {
			state.Receipt.Duplicates++
			continue
		}
		seen[key] = true
		body, err := json.Marshal(row)
		if err != nil {
			return state, err
		}
		var item clickHouseRawRow
		decoder := json.NewDecoder(bytes.NewReader(body))
		decoder.UseNumber()
		if decoder.Decode(&item) != nil {
			return state, errShoppingInput
		}
		rows = append(rows, item)
	}
	batches, err := canonicalRawBatches(rehearsalTable, rows, maxRawOutboxRows)
	if err != nil || len(batches) != 1 {
		return state, errShoppingInput
	}
	state.Input, err = json.Marshal(in)
	if err != nil {
		return state, err
	}
	state.Rows = batches[0].rowsJSON
	state.Receipt = rehearsalReceipt{Schema: "shopping.fixture-receipt.v1", Job: in.Job, Mode: in.Mode, Slot: in.Slot, Run: run, Digest: shoppingDigest(in),
		Raw: true, Outbox: true, Count: len(rows), Duplicates: state.Receipt.Duplicates, Token: batches[0].token, Observed: now}
	if in.Job == "adpick.catalog" {
		for i := range defaultAdpickQueries {
			t := in.Slot.Add(time.Duration(i) * adpickSearchInterval)
			if reserveSearch(state.Calls, t) != nil {
				return state, errFixtureBlocked
			}
			state.Calls = append(state.Calls, t)
		}
	}
	return state, nil
}

type fixtureTarget struct {
	healthy func() bool
	put     func(fixtureLease, string, []byte) error
}

func localFixtureTarget() fixtureTarget {
	return fixtureTarget{func() bool { return true }, fixtureLease.write}
}

// Replay is explicit. Reconcile the original immutable batch first, including a
// crash after the target write and before acknowledgement. Never rewrite drift.
func runFixture(l fixtureLease, in rehearsalInput, now time.Time, replay bool, target fixtureTarget) (rehearsalReceipt, error) {
	var state rehearsalState
	r := &state.Receipt
	if !in.validSlot() || in.Schema != "shopping.fixture.v1" || !l.valid() {
		return *r, errFixtureBlocked
	}
	slot := in.Slot.In(shoppingKST).Format("20060102-1504")
	checkpoint := slot + ".json"
	targetName := slot + ".rows"
	save := func(reason string) (rehearsalReceipt, error) {
		r.Reason = reason
		r.Observed = now
		b, err := json.Marshal(state)
		if err != nil || len(b) > adpickCatalogLimit || l.write(checkpoint, b) != nil {
			return *r, errFixtureBlocked
		}
		return *r, nil
	}
	b, err := l.read(checkpoint, adpickCatalogLimit)
	if errors.Is(err, os.ErrNotExist) {
		if replay || now.Before(in.Slot) || now.Sub(in.Slot) >= 15*time.Minute || !target.healthy() {
			return *r, errFixtureBlocked
		}
		state, err = prepareFixture(in, now)
		if err != nil {
			return *r, err
		}
		if _, err = save("received"); err != nil {
			return *r, err
		}
	} else {
		if err != nil || json.Unmarshal(b, &state) != nil || r.Digest != shoppingDigest(in) || !rawOutboxUUIDPattern.MatchString(r.Run) ||
			r.Public || r.Schema != "shopping.fixture-receipt.v1" || state.Attempts < 0 || state.Attempts > 2 ||
			!r.Raw || !r.Outbox || !r.Slot.Equal(in.Slot) || r.Job != in.Job || r.Mode != in.Mode {
			return *r, errFixtureBlocked
		}
		original, err := json.Marshal(in)
		if err != nil || !bytes.Equal(original, state.Input) {
			return *r, errFixtureBlocked
		}
		if !r.Verified && !replay {
			return *r, nil
		}
	}
	batch, err := decodeRawOutboxPayload(rehearsalTable, state.Rows, r.Token, r.Count)
	if err != nil || !l.valid() || !target.healthy() {
		return *r, errFixtureBlocked
	}
	data, err := l.read(targetName, maxRawOutboxPayloadBytes)
	if errors.Is(err, os.ErrNotExist) && !r.Verified {
		if state.Attempts >= 2 {
			return save("retry_limit")
		}
		state.Attempts++
		r.Load = true
		if _, err = save("load_pending"); err != nil {
			return *r, err
		}
		if target.put(l, targetName, []byte(batch.rowsJSON)) != nil {
			return save("load_unknown")
		}
		data, err = l.read(targetName, maxRawOutboxPayloadBytes)
	}
	ack, e := decodeRawOutboxPayload(rehearsalTable, string(data), r.Token, r.Count)
	if err != nil || e != nil || !slices.Equal(batch.eventUUIDs, ack.eventUUIDs) || !r.Load {
		state.Prices = nil
		r.Verified = false
		r.Aggregated = false
		r.Readback = ""
		return save("readback_failed")
	}
	if r.Verified && r.Aggregated && r.Readback == ack.token {
		return *r, nil
	}
	var rows []shoppingObservation
	if json.Unmarshal(data, &rows) != nil {
		return *r, errShoppingInput
	}
	for _, o := range rows {
		if o.RunID != r.Run || o.Public {
			return *r, errShoppingInput
		}
	}
	r.Verified = true
	r.Readback = ack.token
	analysis, err := analyzeShopping(rows, time.Time{}, now)
	if err != nil {
		return save("aggregation_failed")
	}
	state.Prices = analysis.Prices
	r.Matches = analysis.Matches
	r.Uncertain = analysis.Uncertain
	r.Aggregated = true
	return save("")
}

func rehearseShopping(dir string, data []byte, w io.Writer) error {
	var request struct {
		Input  rehearsalInput `json:"input"`
		Replay bool           `json:"replay"`
	}
	if shoppingDecode(data, &request) != nil {
		return errShoppingInput
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return withFixtureLease(ctx, dir, func(l fixtureLease) error {
		// Isolated replay uses the fixture clock. There is no live scheduling action.
		result, err := runFixture(l, request.Input, request.Input.Slot, request.Replay, localFixtureTarget())
		if err != nil {
			return errFixtureBlocked
		}
		if err := json.NewEncoder(w).Encode(result); err != nil {
			return err
		}
		if result.Reason != "" || !result.Verified || !result.Aggregated {
			return errFixtureBlocked
		}
		return nil
	})
}
