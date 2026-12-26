package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

var slot = time.Date(2026, 12, 25, 11, 25, 0, 0, shoppingKST)

func yesNo(b bool) *bool   { return &b }
func money(n int64) *int64 { return &n }
func testMall(code string) mallFact {
	return mallFact{Code: code, Name: "sample", State: "active", Domain: "shop.example", At: slot.Add(-48 * time.Hour),
		Categories: shoppingCategories, Search: yesNo(true), Biz: yesNo(true), Collect: yesNo(true), Store: yesNo(true), Redistribute: yesNo(true), Evidence: "fixture"}
}
func testShoppingOffer() shoppingOffer {
	return shoppingOffer{AudienceCleared: true, Provider: "adpick", Mall: "a", SourceID: "stable-1", SellerID: "seller1", Title: "Test", Category: "food", OriginalURL: "https://shop.example/item?id=1&utm_source=abc#detail",
		Price: money(100), Shipping: money(0), Option: "base", Condition: "new", Delivery: "next_day", Pack: "one", PriceTerms: "standard", GTIN: "4006381333931", Currency: "KRW", Observed: slot.Add(-time.Hour), ResponseID: "response1"}
}
func TestShoppingInventoryEvidence(t *testing.T) {
	c := newAdpickCoverage(2)
	c.UpdatedAt = slot.Add(-72 * time.Hour).Format(time.RFC3339)
	c.DiscoveryComplete = true
	t.Setenv("ADPICK_PREVIOUS_COVERAGE_REPORT", "")
	observeAdpickMallDirectory(c, []adpickMall{{Name: "new", Code: "n"}, {Name: "removed", Code: "f"}}, "")
	c.Queries = []adpickQueryCoverage{{Category: "stays", Vertical: "travel", Returned: 1, Excluded: 1, MerchantCodes: map[string]int{"x": 1}}}
	c.QueriesCompleted = 1
	facts := []mallFact{}
	for _, code := range []string{"a", "b", "c", "d", "e", "f"} {
		facts = append(facts, testMall(code))
	}
	facts[0].Full = yesNo(true)
	facts[2].Search = yesNo(false)
	facts[2].Curated = yesNo(true)
	facts[3].Search = yesNo(false)
	facts[4].Redistribute = yesNo(false)
	facts[5].State = "ended"
	search := &adpickMallSearchReport{Schema: "adpick.mall-search-coverage.v1", ConfiguredMalls: 2, SearchesCompleted: 1, Malls: []adpickMallSearchResult{{Code: "b", Status: "searched"}, {Code: "n", Status: "unverified_response"}}}
	report, e := buildInventory(inventoryInput{*c, facts, search}, slot)
	if e != nil || report.Complete || len(report.Malls) != 8 {
		t.Fatal(report, e)
	}
	for i, class := range []string{"A", "B", "C", "D", "E", "F", "D", "F"} {
		m := report.Malls[i]
		if m.Class != class || m.Stored != nil {
			t.Fatal(m)
		}
	}
	if n := report.Malls[1].TargetedOffers; n == nil || *n != 0 {
		t.Fatal("zero hits distinct from failure")
	}
	if report.Malls[6].TargetedOffers != nil || report.Malls[6].Contract != "blocked" || report.Malls[7].Samples != 1 {
		t.Fatal("bad coverage")
	}
	if facts[0].route(slot) != "catalog" || facts[1].route(slot) != "biz" || facts[2].route(slot) != "curated" || facts[3].route(slot) != "" {
		t.Fatal("contract priority")
	}
	c.Queries[0].NewOffers = 1
	if _, e := buildInventory(inventoryInput{*c, nil, nil}, slot); e == nil {
		t.Fatal("inconsistent counts")
	}
	for _, raw := range []string{`{"coverage":{},"coverage":{}}`, `{"url":"x"}`, `{}{}`} {
		if shoppingOffline([]string{"--shopping-inspect"}, strings.NewReader(raw), &bytes.Buffer{}) == nil {
			t.Fatal("ambiguous evidence accepted")
		}
	}
}

func TestShoppingObservations(t *testing.T) {
	run := NewUUIDv7()
	normalize := func(o shoppingOffer) shoppingObservation {
		r, e := normalizeShopping(o, testMall(o.Mall), run, slot)
		if e != nil {
			t.Fatal(e)
		}
		return r
	}
	first := testShoppingOffer()
	first.Description = "private"
	x := normalize(first)
	if x.Description != "" || x.ImageURL != "" || x.Stock != "unknown" || x.Sale != "unknown" || x.Public || x.CanonicalURL != "https://shop.example/item?id=1" || x.EventID[14] != '7' || x.VersionID[14] != '7' {
		t.Fatal(x)
	}
	changed := first
	changed.OriginalURL = "https://shop.example/relisted"
	changed.Price = money(80)
	changed.Observed = slot
	y := normalize(changed)
	if x.Key != y.Key {
		t.Fatal("URL replaced stable ID")
	}
	variant := first
	variant.Option = "red"
	z := normalize(variant)
	other := first
	other.Provider = "gmarket"
	other.Mall = "gmarket"
	other.Monetizable = yesNo(true)
	g := normalize(other)
	if g.Monetizable != nil || g.AffiliateState != "unknown" || g.Key == x.Key {
		t.Fatal("inherited affiliation")
	}
	unknown := first
	unknown.GTIN = "123"
	unknown.SellerID = "other"
	u := normalize(unknown)
	a, e := analyzeShopping([]shoppingObservation{y, x, x, z, g, u}, slot.Add(-time.Hour), slot)
	if e != nil || len(a.Current) != 4 || a.Matches != 1 || a.Duplicates != 1 || a.Uncertain != 1 || !a.Current[x.Key].FirstObserved.Equal(x.Observed) {
		t.Fatal(e, a)
	}
	p := a.Prices[x.Key]
	if p.Count != 2 || *p.Change != -20 || *p.High != 100 || *p.Low != 80 || *p.Latest != 80 || *p.Previous != 100 {
		t.Fatal(p)
	}
	single, _ := analyzeShopping([]shoppingObservation{x, y}, slot, slot)
	if single.Prices[x.Key].Previous != nil || single.Prices[x.Key].Count != 1 {
		t.Fatal("invented history")
	}
	for _, patch := range []func(*shoppingOffer){
		func(o *shoppingOffer) { o.Condition = "used" }, func(o *shoppingOffer) { o.Condition = "refurbished" },
		func(o *shoppingOffer) { o.Pack = "two" }, func(o *shoppingOffer) { o.Shipping = money(99) },
		func(o *shoppingOffer) { o.PriceTerms = "member" }, func(o *shoppingOffer) { o.Delivery = "pickup" },
	} {
		item := first
		patch(&item)
		r := normalize(item)
		if r.Key == x.Key || r.MatchKey == x.MatchKey {
			t.Fatal("merged variants")
		}
	}
	for _, c := range shoppingCategories {
		o := first
		o.Category = c
		normalize(o)
	}
	for _, url := range []string{"https://link.adpick.co.kr/no", "https://shop.example/item?redirect=x", "http://shop.example/item", "https://shop.example@evil.example/"} {
		item := first
		item.OriginalURL = url
		if _, e := normalizeShopping(item, testMall("a"), run, slot); e == nil {
			t.Fatal("untrusted URL")
		}
	}
	m := testMall("a")
	unapproved := first
	unapproved.AudienceCleared = false
	if _, e := normalizeShopping(unapproved, m, run, slot); e == nil {
		t.Fatal("audience restriction")
	}
	m.Redistribute = yesNo(false)
	if _, e := normalizeShopping(first, m, run, slot); e == nil {
		t.Fatal("restricted")
	}
}

func exampleRehearsal() rehearsalInput {
	return rehearsalInput{"shopping.fixture.v1", "adpick.catalog", "catalog", slot, []mallFact{testMall("a")}, []shoppingOffer{testShoppingOffer(), testShoppingOffer()}}
}

func TestShoppingAdmissionRecovery(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if os.Chmod(dir, 0700) != nil {
		t.Fatal("chmod")
	}
	in := exampleRehearsal()
	target := localFixtureTarget()
	execute := func(input rehearsalInput, now time.Time, replay bool) (result rehearsalReceipt, err error) {
		err = withFixtureLease(ctx, dir, func(l fixtureLease) error {
			var e error
			result, e = runFixture(l, input, now, replay, target)
			return e
		})
		return
	}
	if _, err := execute(in, slot.Add(15*time.Minute), false); err == nil {
		t.Fatal("late")
	}
	target.healthy = func() bool { return false }
	if _, err := execute(in, slot, false); err == nil {
		t.Fatal("pressure")
	}
	target.healthy = func() bool { return true }
	target.put = func(fixtureLease, string, []byte) error { return errors.New("load failed") }
	a, e := execute(in, slot, false)
	if e != nil || !a.Raw || !a.Outbox || a.Aggregated || a.Verified || a.Reason != "load_unknown" || a.Count != 1 || a.Duplicates != 1 {
		t.Fatal(a, e)
	}
	target = localFixtureTarget()
	b, e := execute(in, slot, false)
	if e != nil || b.Load != a.Load || b.Verified || b.Run != a.Run {
		t.Fatal("implicit retry", e)
	}
	b, e = execute(in, slot.Add(2*time.Hour), true)
	if e != nil || !b.Verified || !b.Aggregated || b.Public || b.Token != a.Token || b.Run != a.Run || b.Token != b.Readback {
		t.Fatal(b, e)
	}
	repeat, e := execute(in, slot.Add(3*time.Hour), false)
	if e != nil || repeat.Run != a.Run || !repeat.Observed.Equal(b.Observed) {
		t.Fatal("receipt not reused")
	}
	changed := exampleRehearsal()
	changed.Offers[0].Title = "other"
	if _, err := execute(changed, slot, false); err == nil {
		t.Fatal("daily limit")
	}
	if err := os.WriteFile(filepath.Join(dir, "20261225-1125.rows"), []byte("[]"), 0600); err != nil {
		t.Fatal(err)
	}
	bad, e := execute(in, slot, true)
	if e != nil || bad.Verified || bad.Aggregated || bad.Reason != "readback_failed" {
		t.Fatal(bad, e)
	}
	if err := withFixtureLease(ctx, dir, func(l fixtureLease) error {
		if _, e := execute(in, slot, true); e == nil {
			t.Fatal("concurrent writer")
		}
		if atomicFixture(l.root, "epoch", []byte("other")) != nil || l.write("forbidden", nil) == nil {
			t.Fatal("stale fence")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if reserveSearch([]time.Time{slot, slot, slot, slot, slot, slot, slot, slot, slot, slot}, slot) == nil {
		t.Fatal("rate")
	}
	if _, err := execute(rehearsalInput{Schema: in.Schema, Job: "shopping.exception", Slot: slot}, slot, false); err == nil {
		t.Fatal("excluded")
	}
}

func TestShoppingGmarketLostAckAndCLI(t *testing.T) {
	dir := t.TempDir()
	if os.Chmod(dir, 0700) != nil {
		t.Fatal("chmod")
	}
	in := exampleRehearsal()
	in.Job = "gmarket.enrich"
	in.Mode = "detail"
	in.Slot = slot.Add(-6*time.Hour - 45*time.Minute)
	for i := range in.Offers {
		in.Offers[i].Provider = "gmarket"
		in.Offers[i].Observed = in.Slot
	}
	if err := withFixtureLease(context.Background(), dir, func(l fixtureLease) error {
		target := localFixtureTarget()
		target.put = func(l fixtureLease, name string, b []byte) error {
			if err := l.write(name, b); err != nil {
				t.Fatal(err)
			}
			return errFixtureBlocked
		}
		a, e := runFixture(l, in, in.Slot, false, target)
		if e != nil || a.Verified || a.Aggregated {
			t.Fatal(a, e)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	req, _ := json.Marshal(map[string]any{"input": in, "replay": true})
	var out bytes.Buffer
	if e := shoppingOffline([]string{"--shopping-rehearse", dir}, bytes.NewReader(req), &out); e != nil {
		t.Fatal(e)
	}
	var r rehearsalReceipt
	if json.Unmarshal(out.Bytes(), &r) != nil || !r.Verified || !r.Aggregated || r.Public || strings.Contains(out.String(), "https") {
		t.Fatal(out.String())
	}
}
