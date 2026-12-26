package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

var errShoppingInput = errors.New("invalid shopping evidence")

// Private owner facts. Absence never grants permission. One dated event per
// observed change, including explicit suspensions. Directory absence is not an end.
type mallFact struct {
	Code                                             string    `json:"code"`
	Name                                             string    `json:"name"`
	Domain                                           string    `json:"domain"`
	Website                                          string    `json:"website"`
	State                                            string    `json:"state"`
	At                                               time.Time `json:"at"`
	Start, End, LastSuccess, LastValidated           *time.Time
	Evidence                                         string   `json:"evidence"`
	Categories                                       []string `json:"categories"`
	Full, Search, Feed, Biz, Direct, Curated, Other  *bool
	Collect, Store, Redistribute, Image, Description *bool
	ImageTerms, Restrictions, Exclusions, Block      string
}

func granted(b *bool) bool { return b != nil && *b }
func denied(b *bool) bool  { return b != nil && !*b }

func (m mallFact) classify(observed bool) (string, string) {
	if m.State != "active" || m.At.Before(valueTime(m.Start)) || (m.End != nil && !m.At.Before(*m.End)) {
		return "F", "inactive_or_unknown"
	}
	if m.Block != "" || denied(m.Collect) || denied(m.Store) || denied(m.Redistribute) || strings.EqualFold(m.Code, "COUPANG") {
		return "E", "restricted"
	}
	switch {
	case granted(m.Full):
		return "A", "catalog"
	case granted(m.Search) || granted(m.Direct) || observed && !denied(m.Search):
		return "B", "search"
	case granted(m.Curated):
		return "C", "curated"
	default:
		return "D", "directory_only"
	}
}

func valueTime(t *time.Time) time.Time {
	if t != nil {
		return *t
	}
	return time.Time{}
}

// Select a contracted source only. No account-specific rights are inferred from
// directory presence, a search hit or the existence of a public URL.
func (m mallFact) route(now time.Time) string {
	if now.Before(m.At) || now.Before(valueTime(m.Start)) || m.End != nil && !now.Before(*m.End) ||
		m.Evidence == "" || !granted(m.Collect) || !granted(m.Store) {
		return ""
	}
	class, _ := m.classify(false)
	if class == "F" || class == "E" {
		return ""
	}
	switch {
	case granted(m.Full):
		return "catalog"
	case granted(m.Biz) && granted(m.Search):
		return "biz"
	case granted(m.Direct):
		return "direct"
	case granted(m.Curated):
		return "curated"
	case granted(m.Search):
		return "search"
	case granted(m.Other):
		return "other"
	}
	return ""
}

type inventoryInput struct {
	Coverage adpickCoverage          `json:"coverage"`
	Facts    []mallFact              `json:"facts"`
	Search   *adpickMallSearchReport `json:"search,omitempty"`
}
type mallSummary struct {
	Code            string     `json:"code"`
	Name            string     `json:"name"`
	State           string     `json:"state"`
	At              time.Time  `json:"at"`
	Class           string     `json:"class"`
	Basis           string     `json:"basis"`
	Directory       bool       `json:"directory"`
	Samples         int        `json:"samples"`
	Targeted        string     `json:"targeted"`
	TargetedOffers  *int       `json:"targeted_offers"`
	SearchSupported *bool      `json:"search_supported"`
	Contract        string     `json:"contract"`
	Stored          *int       `json:"stored"`
	LastValidated   *time.Time `json:"last_validated"`
	LastSuccess     *time.Time `json:"last_success"`
}
type querySummary struct {
	Category   string `json:"category"`
	Returned   int    `json:"returned"`
	New        int    `json:"new"`
	Duplicates int    `json:"duplicates"`
	Invalid    int    `json:"invalid"`
	Excluded   int    `json:"excluded"`
}
type shoppingReport struct {
	Schema    string         `json:"schema"`
	Observed  time.Time      `json:"observed_at"`
	Planned   int            `json:"planned"`
	Complete  bool           `json:"complete"`
	Published bool           `json:"reported_publication"`
	Queries   []querySummary `json:"queries"`
	Malls     []mallSummary  `json:"malls"`
}

func buildInventory(in inventoryInput, now time.Time) (shoppingReport, error) {
	c := in.Coverage
	at, e := time.Parse(time.RFC3339, c.UpdatedAt)
	var empty shoppingReport
	if e != nil || at.IsZero() || at.After(now) || !c.DiscoveryComplete || len(c.MallDirectory) < 1 || len(c.MallDirectory) > adpickMaximumDirectoryMalls ||
		c.QueriesPlanned < 0 || c.QueriesPlanned > adpickMaximumQueries || len(c.Queries) != c.QueriesCompleted || c.QueriesCompleted > c.QueriesPlanned ||
		(c.PublicationComplete && !c.CollectionComplete) || c.CollectionComplete && c.QueriesCompleted != c.QueriesPlanned || len(in.Facts) > 5000 {
		return empty, errShoppingInput
	}
	out := shoppingReport{"shopping.inventory.v1", at, c.QueriesPlanned, c.CollectionComplete, c.PublicationComplete, []querySummary{}, []mallSummary{}}
	facts := map[string]mallFact{}
	directory := map[string]bool{}
	for _, m := range c.MallDirectory {
		if directory[m.Code] || !adpickCodePattern.MatchString(m.Code) || m.Name == "" {
			return empty, errShoppingInput
		}
		directory[m.Code] = true
		facts[m.Code] = mallFact{Code: m.Code, Name: m.Name, State: "active", At: at, Evidence: "biz_directory"}
	}
	samples := map[string]int{}
	for _, q := range c.Queries {
		if !validAdpickCategory(q.Vertical, q.Category) || q.Returned > 20 || max(q.NewOffers, q.Invalid, q.Excluded, q.Duplicates) > 20 || min(q.NewOffers, q.Invalid, q.Excluded, q.Duplicates) < 0 || q.NewOffers+q.Invalid+q.Excluded+q.Duplicates != q.Returned {
			return empty, errShoppingInput
		}
		total := 0
		for code, n := range q.MerchantCodes {
			if !adpickCodePattern.MatchString(code) || n < 1 || n > 20 {
				return empty, errShoppingInput
			}
			total += n
			samples[code] += n
			if _, ok := facts[code]; !ok {
				facts[code] = mallFact{Code: code, State: "unknown", At: at}
			}
		}
		if total > q.Returned {
			return empty, errShoppingInput
		}
		out.Queries = append(out.Queries, querySummary{q.Category, q.Returned, q.NewOffers, q.Duplicates, q.Invalid, q.Excluded})
	}
	// Validate the whole event sequence before reducing it to a current projection.
	changes := append([]mallFact(nil), in.Facts...)
	sort.Slice(changes, func(i, j int) bool { return changes[i].At.Before(changes[j].At) })
	seenAt := map[string]time.Time{}
	for _, f := range changes {
		if !adpickCodePattern.MatchString(f.Code) || f.Evidence == "" || f.At.IsZero() || f.At.After(now) || valueTime(f.LastSuccess).After(f.At) || valueTime(f.LastValidated).After(f.At) ||
			(f.State != "active" && f.State != "ended" && f.State != "paused" && f.State != "unknown") {
			return empty, errShoppingInput
		}
		old := facts[f.Code]
		if seenAt[f.Code].Equal(f.At) || (f.Start != nil && f.End != nil && !f.End.After(*f.Start)) {
			return empty, errShoppingInput
		}
		seenAt[f.Code] = f.At
		if old.At.After(f.At) {
			continue
		}
		if f.Name == "" {
			f.Name = old.Name
		}
		facts[f.Code] = f
	}
	targets := map[string]adpickMallSearchResult{}
	if in.Search != nil {
		searched := 0
		if in.Search.Schema != "adpick.mall-search-coverage.v1" || len(in.Search.Malls) != in.Search.ConfiguredMalls {
			return empty, errShoppingInput
		}
		for _, r := range in.Search.Malls {
			if _, ok := facts[r.Code]; !ok || targets[r.Code].Code != "" || r.Offers < 0 || r.Offers > 20 {
				return empty, errShoppingInput
			}
			if r.Status == "searched" {
				searched++
			} else if r.Offers != 0 {
				return empty, errShoppingInput
			}
			switch r.Status {
			case "searched", "pending", "unverified_response", "not_in_current_directory":
			default:
				return empty, errShoppingInput
			}
			targets[r.Code] = r
		}
		if searched != in.Search.SearchesCompleted || in.Search.Complete != (searched == len(in.Search.Malls)) {
			return empty, errShoppingInput
		}
	}
	if len(facts) > adpickMaximumDirectoryMalls {
		return empty, errShoppingInput
	}
	for code, f := range facts {
		if utf8.RuneCountInString(f.Name) > 100 || strings.ContainsAny(f.Name, ":/\\@\n\r\t") {
			return empty, errShoppingInput
		}
		t := targets[code]
		var n *int
		if t.Status == "searched" {
			n = &t.Offers
		}
		if t.Status == "" {
			t.Status = "unknown"
		}
		if f.End != nil && !now.Before(*f.End) {
			f.State = "ended"
		}
		class, basis := f.classify(samples[code] > 0 || n != nil)
		if class == "B" && !granted(f.Search) && !granted(f.Direct) {
			basis = "sample_only"
			if n != nil {
				basis = "targeted"
			}
		}
		route := f.route(now)
		if route == "" {
			route = "blocked"
		}
		out.Malls = append(out.Malls, mallSummary{
			Code: code, Name: f.Name, State: f.State, At: f.At, Class: class, Basis: basis,
			Directory: directory[code], Samples: samples[code], Targeted: t.Status, TargetedOffers: n,
			SearchSupported: f.Search, Contract: route, LastValidated: f.LastValidated, LastSuccess: f.LastSuccess,
		})
	}
	sort.Slice(out.Malls, func(i, j int) bool { return out.Malls[i].Code < out.Malls[j].Code })
	return out, nil
}

func shoppingDecode(data []byte, target any) error {
	if len(data) > 4<<20 || !utf8.Valid(data) || !uniqueBoundedJSON(data, 10) {
		return errShoppingInput
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if d.Decode(target) != nil {
		return errShoppingInput
	}
	return nil
}
func shoppingOffline(args []string, r io.Reader, w io.Writer) error {
	data, err := io.ReadAll(io.LimitReader(r, (4<<20)+1))
	if err != nil {
		return errShoppingInput
	}
	switch {
	case len(args) == 1 && args[0] == "--shopping-inspect":
		var in inventoryInput
		if shoppingDecode(data, &in) != nil {
			return errShoppingInput
		}
		out, e := buildInventory(in, time.Now())
		if e != nil {
			return e
		}
		return json.NewEncoder(w).Encode(out)
	case len(args) == 2 && args[0] == "--shopping-rehearse":
		return rehearseShopping(args[1], data, w)
	default:
		return errShoppingInput
	}
}
