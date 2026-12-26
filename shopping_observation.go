package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"
)

// Private product payload. Missing fields are unknown, never inferred from the
// absence of a hit. Prices are integer minor units of the identified currency.
type shoppingOffer struct {
	AudienceCleared                                                   bool
	Provider, Mall, SourceID, SellerID, Title, Brand, Model, Category string
	GTIN, EAN, ISBN, Description, OriginalURL, ImageURL               string
	Price, NormalPrice, Shipping                                      *int64
	Currency, Option, Condition, Pack, Delivery, PriceTerms           string
	Sale, Stock                                                       string
	Monetizable                                                       *bool
	Observed                                                          time.Time
	ResponseID                                                        string
}
type shoppingObservation struct {
	shoppingOffer
	Key, CanonicalURL, AffiliateState, MatchKey, Confidence, Validation string
	EventID                                                             string `json:"event_uuid"`
	RunID, VersionID                                                    string
	FirstObserved, LastObserved, LastVerified                           time.Time
	Public                                                              bool
}

var shoppingCategories = []string{"general", "fashion", "beauty", "food", "household", "electronics", "computers", "kids", "furniture", "books", "sports", "used", "travel", "services", "other"}
var fixtureDomain = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,60}\.example$`)
var currencyCode = regexp.MustCompile(`^[A-Z]{3}$`)

func shoppingDigest(parts ...any) string {
	b, err := json.Marshal(parts)
	if err != nil {
		panic(err)
	}
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

// Preserve identity-bearing query parameters. No redirect resolution, provider
// links or implicit conversion from an affiliate identity to a product identity.
func shoppingCanonical(raw, domain string) string {
	if raw == "" || !fixtureDomain.MatchString(domain) || len(raw) > 2048 {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil || strings.ToLower(u.Host) != domain || strings.Contains(u.Path, "\\") {
		return ""
	}
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return ""
	}
	for k, v := range q {
		switch strings.ToLower(k) {
		case "utm_source", "utm_medium", "utm_campaign", "utm_content", "utm_term", "gclid":
			q.Del(k)
		case "id", "item", "sku", "variant", "option", "product":
			if len(v) != 1 || !adpickCodePattern.MatchString(v[0]) {
				return ""
			}
		default:
			return ""
		}
	}
	u.Host = domain
	u.Fragment = ""
	u.RawQuery = q.Encode()
	return u.String()
}

func tradeID(o shoppingOffer) string {
	id := ""
	for i, v := range []string{o.GTIN, o.EAN, o.ISBN} {
		if v == "" {
			continue
		}
		if !slices.Contains([]int{8, 12, 13, 14}, len(v)) || i == 1 && len(v) != 8 && len(v) != 13 || i == 2 && (len(v) != 13 || !(strings.HasPrefix(v, "978") || strings.HasPrefix(v, "979"))) {
			return ""
		}
		sum := 0
		for j := 0; j < len(v); j++ {
			digit := v[len(v)-1-j]
			if digit < '0' || digit > '9' {
				return ""
			}
			sum += int(digit-'0') * (1 + 2*(j%2))
		}
		normalized := strings.Repeat("0", 14-len(v)) + v
		if sum == 0 || sum%10 != 0 || id != "" && normalized != id {
			return ""
		}
		id = normalized
	}
	return id
}

func normalizeShopping(o shoppingOffer, m mallFact, run string, now time.Time) (shoppingObservation, error) {
	var bad shoppingObservation
	if !o.AudienceCleared || !fixtureDomain.MatchString(m.Domain) || m.Code != o.Mall || !adpickCodePattern.MatchString(m.Code) || !rawOutboxUUIDPattern.MatchString(run) ||
		!slices.Contains([]string{"adpick", "gmarket", "merchant"}, o.Provider) || !adpickCodePattern.MatchString(o.ResponseID) ||
		o.SourceID != "" && !adpickCodePattern.MatchString(o.SourceID) || o.SellerID != "" && !adpickCodePattern.MatchString(o.SellerID) ||
		o.Observed.IsZero() || o.Observed.After(now) || o.Observed.Before(m.At) || o.Observed.Before(valueTime(m.Start)) || m.route(now) == "" ||
		!slices.Contains(shoppingCategories, o.Category) || !slices.Contains(m.Categories, o.Category) ||
		!slices.Contains([]string{"", "available", "ended", "unknown"}, o.Sale) || !slices.Contains([]string{"", "in", "out", "unknown"}, o.Stock) ||
		!slices.Contains([]string{"", "new", "refurbished", "used"}, o.Condition) {
		return bad, errShoppingInput
	}
	for _, p := range []*int64{o.Price, o.NormalPrice, o.Shipping} {
		if p != nil && (*p < 0 || !currencyCode.MatchString(o.Currency)) {
			return bad, errShoppingInput
		}
	}
	o.Title = adpickText(o.Title, 300)
	if o.Title == "" {
		return bad, errShoppingInput
	}
	if !granted(m.Description) {
		o.Description = ""
	}
	if !granted(m.Image) || m.ImageTerms == "" || shoppingCanonical(o.ImageURL, m.Domain) == "" {
		o.ImageURL = ""
	}
	canonical := shoppingCanonical(o.OriginalURL, m.Domain)
	if canonical == "" && o.OriginalURL != "" {
		return bad, errShoppingInput
	}
	identity := []string{"seller", o.SellerID}
	if o.SellerID == "" {
		identity = []string{"source", o.Provider, o.SourceID}
	}
	if o.SourceID == "" && o.SellerID == "" {
		if canonical == "" {
			return bad, errShoppingInput
		}
		identity = []string{"url", canonical}
	}
	if o.Sale == "" {
		o.Sale = "unknown"
	}
	if o.Stock == "" {
		o.Stock = "unknown"
	}
	if o.Provider != "adpick" || m.Exclusions != "" || m.Restrictions != "" {
		o.Monetizable = nil
	}
	variant := []any{o.Option, o.Condition, o.Pack, o.Delivery, o.Shipping, o.PriceTerms, o.Currency}
	row := shoppingObservation{shoppingOffer: o, CanonicalURL: canonical, Key: shoppingDigest(m.Code, identity, variant),
		EventID: NewUUIDv7(), VersionID: NewUUIDv7(), RunID: run, FirstObserved: o.Observed, LastObserved: o.Observed, LastVerified: o.Observed,
		AffiliateState: m.State, Confidence: "uncertain", Validation: "fixture_validated"}
	if o.Provider != "adpick" {
		row.AffiliateState = "unknown"
	}
	// No title or model-only joins. Unknown variant or price terms disqualify comparison.
	if id := tradeID(o); id != "" && o.Sale != "ended" && o.Stock != "out" && o.Price != nil && o.Shipping != nil && o.Option != "" && o.Condition != "" && o.Pack != "" && o.Delivery != "" && o.PriceTerms != "" {
		row.Confidence = "trade_id"
		row.MatchKey = shoppingDigest(id, variant, o.Brand, o.Model)
	}
	return row, nil
}

type priceSummary struct {
	From, To                            time.Time
	Count                               int
	Latest, Previous, Change, Low, High *int64
}
type shoppingAnalysis struct {
	Duplicates, Matches, Uncertain int
	Current                        map[string]shoppingObservation
	Prices                         map[string]priceSummary
}

// A repeated result at the same instant is one observation. Retain later
// observations even if price is unchanged. Conflicting prices fail closed.
func analyzeShopping(rows []shoppingObservation, from, to time.Time) (shoppingAnalysis, error) {
	out := shoppingAnalysis{Current: map[string]shoppingObservation{}, Prices: map[string]priceSummary{}}
	ordered := slices.Clone(rows)
	sort.SliceStable(ordered, func(i, j int) bool { return ordered[i].Observed.Before(ordered[j].Observed) })
	groups := map[string]map[string]bool{}
	for _, o := range ordered {
		if o.Observed.Before(from) || o.Observed.After(to) {
			continue
		}
		if old, ok := out.Current[o.Key]; ok {
			if old.Observed.Equal(o.Observed) {
				if shoppingDigest(old.Price, old.NormalPrice, old.Sale, old.Stock, tradeID(old.shoppingOffer)) != shoppingDigest(o.Price, o.NormalPrice, o.Sale, o.Stock, tradeID(o.shoppingOffer)) {
					return out, errShoppingInput
				}
				out.Duplicates++
				continue
			}
			o.FirstObserved = old.FirstObserved
		}
		out.Current[o.Key] = o
		if o.Price == nil {
			continue
		}
		series := out.Prices[o.Key]
		if series.Count == 0 {
			series.From = o.Observed
			series.Low = o.Price
			series.High = o.Price
		}
		series.Count++
		series.To = o.Observed
		series.Previous, series.Latest = series.Latest, o.Price
		if series.Previous != nil {
			delta := *o.Price - *series.Previous
			series.Change = &delta
		}
		if *o.Price < *series.Low {
			series.Low = o.Price
		}
		if *o.Price > *series.High {
			series.High = o.Price
		}
		out.Prices[o.Key] = series
	}
	for _, o := range out.Current {
		if o.MatchKey == "" {
			out.Uncertain++
			continue
		}
		if groups[o.MatchKey] == nil {
			groups[o.MatchKey] = map[string]bool{}
		}
		groups[o.MatchKey][o.Mall] = true
	}
	for _, sellers := range groups {
		if len(sellers) > 1 {
			out.Matches++
		}
	}
	return out, nil
}
