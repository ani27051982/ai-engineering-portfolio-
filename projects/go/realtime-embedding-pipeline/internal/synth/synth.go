// Author: Animesh Kumar Dubey

// Package synth generates a deterministic stream of change events from a
// fictional support desk: tickets and knowledge articles being created,
// updated and deleted, with the faults a real stream has (redelivered
// duplicates, stale out-of-order versions, and poison records). The same seed
// always yields the same events, and the issue behind every ticket and article
// is kept as a label for the search evaluation.
package synth

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/domain"
)

// Event kinds in a generated stream.
const (
	KindNormal    = "normal"
	KindDuplicate = "duplicate" // the same event (same event_id) sent again
	KindStale     = "stale"     // an older version re-sent after a newer one
	KindPoison    = "poison"    // not JSON, not valid, or keyed wrongly
)

// Options shape the generated stream.
type Options struct {
	Seed              uint64
	Tickets           int
	Tenants           []string
	OtherTenantShare  float64 // share of tickets for the tenants after the first
	MaxUpdates        int
	DeleteRate        float64
	ArticleUpdateRate float64
	DuplicateRate     float64
	StaleRate         float64
	PoisonRate        float64
	Start             time.Time
	Span              time.Duration
}

// DefaultOptions is the stream used by the README, the bench and the evaluation.
func DefaultOptions() Options {
	return Options{
		Seed: 7, Tickets: 400, Tenants: []string{"demo", "other"}, OtherTenantShare: 0.15,
		MaxUpdates: 3, DeleteRate: 0.03, ArticleUpdateRate: 0.25,
		DuplicateRate: 0.02, StaleRate: 0.01, PoisonRate: 0.003,
		Start: time.Date(2026, 11, 2, 8, 0, 0, 0, time.UTC), Span: 72 * time.Hour,
	}
}

// Event is one record to produce.
type Event struct {
	Key     string            `json:"key"`
	Value   json.RawMessage   `json:"value"`
	Headers map[string]string `json:"headers,omitempty"`
	Kind    string            `json:"kind"`
}

// Labels say which issue every entity is about (empty for general articles).
type Labels struct {
	Seed    uint64            `json:"seed"`
	Issue   map[string]string `json:"issue"`   // tenant/entity_id -> issue key
	Kind    map[string]string `json:"kind"`    // tenant/entity_id -> ticket or article
	Deleted map[string]bool   `json:"deleted"` // tenant/entity_id deleted at the end of the stream
}

// Stats counts what was generated.
type Stats struct {
	Events     int `json:"events"`
	Tickets    int `json:"tickets"`
	Articles   int `json:"articles"`
	Creates    int `json:"creates"`
	Updates    int `json:"updates"`
	Deletes    int `json:"deletes"`
	Duplicates int `json:"duplicates"`
	Stale      int `json:"stale"`
	Poison     int `json:"poison"`
}

// Dataset is a generated stream with its labels.
type Dataset struct {
	Events []Event `json:"events"`
	Labels Labels  `json:"labels"`
	Stats  Stats   `json:"stats"`
}

// Headers are the standard headers of a cdc.event record.
func Headers(tenant string) map[string]string {
	return map[string]string{
		"event-type":     "cdc.event",
		"schema-version": "1",
		"content-type":   "application/json",
		"producer":       "embedpipe-generate",
		"tenant-id":      tenant,
	}
}

type gen struct {
	opt    Options
	rng    *rand.Rand
	labels Labels
	stats  Stats
	evs    []timed
	lsn    int64
}

type timed struct {
	at  time.Time
	seq int
	ev  Event
	env domain.Envelope
}

// Generate builds the stream.
func Generate(opt Options) Dataset {
	def := DefaultOptions()
	if len(opt.Tenants) == 0 {
		opt.Tenants = def.Tenants
	}
	if opt.Start.IsZero() {
		opt.Start = def.Start
	}
	if opt.Span <= 0 {
		opt.Span = def.Span
	}
	g := &gen{opt: opt, rng: rand.New(rand.NewPCG(opt.Seed, opt.Seed^0x9e3779b97f4a7c15)),
		labels: Labels{Seed: opt.Seed, Issue: map[string]string{}, Kind: map[string]string{}, Deleted: map[string]bool{}}}
	for _, t := range opt.Tenants {
		g.articles(t)
	}
	next := map[string]int{}
	for range opt.Tickets {
		tenant := opt.Tenants[0]
		if len(opt.Tenants) > 1 && g.rng.Float64() < opt.OtherTenantShare {
			tenant = opt.Tenants[1+g.rng.IntN(len(opt.Tenants)-1)]
		}
		next[tenant]++
		g.ticket(tenant, fmt.Sprintf("TCK-%06d", next[tenant]))
	}
	slices.SortStableFunc(g.evs, func(a, b timed) int {
		if c := a.at.Compare(b.at); c != 0 {
			return c
		}
		return a.seq - b.seq
	})
	out := make([]Event, 0, len(g.evs)+len(g.evs)/20)
	type pending struct {
		at int
		ev Event
	}
	var later []pending
	for i, t := range g.evs {
		out = append(out, t.ev)
		g.stats.Events++
		if g.rng.Float64() < opt.DuplicateRate {
			later = append(later, pending{i + 1 + g.rng.IntN(5), dup(t.ev, KindDuplicate)})
		}
		if t.env.Version > 1 && t.env.Before != nil && g.rng.Float64() < opt.StaleRate*3 {
			later = append(later, pending{i + 1 + g.rng.IntN(5), g.stale(t.env)})
		}
		if g.rng.Float64() < opt.PoisonRate {
			later = append(later, pending{i + 1, g.poison(t.ev, t.env)})
		}
		var keep []pending
		for _, p := range later {
			if p.at <= i+1 {
				out = append(out, p.ev)
				g.count(p.ev.Kind)
			} else {
				keep = append(keep, p)
			}
		}
		later = keep
	}
	for _, p := range later {
		out = append(out, p.ev)
		g.count(p.ev.Kind)
	}
	return Dataset{Events: out, Labels: g.labels, Stats: g.stats}
}

func (g *gen) count(kind string) {
	g.stats.Events++
	switch kind {
	case KindDuplicate:
		g.stats.Duplicates++
	case KindStale:
		g.stats.Stale++
	case KindPoison:
		g.stats.Poison++
	}
}

func dup(ev Event, kind string) Event {
	h := map[string]string{}
	for k, v := range ev.Headers {
		h[k] = v
	}
	return Event{Key: ev.Key, Value: slices.Clone(ev.Value), Headers: h, Kind: kind}
}

func (g *gen) eventID() string {
	return fmt.Sprintf("%08x-%04x-4%03x-%04x-%012x", g.rng.Uint32(), g.rng.Uint32()&0xffff,
		g.rng.Uint32()&0xfff, 0x8000|g.rng.Uint32()&0x3fff, g.rng.Uint64()&0xffffffffffff)
}

func (g *gen) emit(at time.Time, env domain.Envelope) {
	env.SchemaVersion = 1
	env.EventID = g.eventID()
	g.lsn += 1 + int64(g.rng.IntN(200))
	table := "tickets"
	if env.Kind == domain.KindArticle {
		table = "kb_articles"
	}
	env.Source = domain.Source{System: "helpdesk", DB: "helpdesk", Table: table, TsMS: at.UnixMilli(), LSN: 1_000_000 + g.lsn}
	env.TsMS = at.Add(time.Duration(20+g.rng.IntN(200)) * time.Millisecond).UnixMilli()
	value, err := json.Marshal(env)
	if err != nil {
		panic(err) // cannot happen: every field is marshalable
	}
	switch env.Op {
	case domain.OpCreate:
		g.stats.Creates++
	case domain.OpUpdate:
		g.stats.Updates++
	case domain.OpDelete:
		g.stats.Deletes++
	}
	g.evs = append(g.evs, timed{at: at, seq: len(g.evs), env: env,
		ev: Event{Key: env.Key(), Value: value, Headers: Headers(env.TenantID), Kind: KindNormal}})
}

func (g *gen) pick(xs []string) string { return xs[g.rng.IntN(len(xs))] }

func articleBody(a ArticleText, note string) string {
	b := "Symptoms: " + a.Symptoms + "\n\nCause: " + a.Cause + "\n\nResolution: " + a.Resolution
	if note != "" {
		b += "\n\nNote: " + note
	}
	return b
}

var articleNotes = []string{
	"This article was reviewed by the support team this month.",
	"Screenshots were updated for the new settings layout.",
	"The steps also apply to the Business plan.",
}

func (g *gen) articles(tenant string) {
	type art struct {
		a     ArticleText
		issue string
		prod  string
	}
	var all []art
	for _, is := range Issues {
		all = append(all, art{is.Article, is.Key, is.Product})
	}
	for _, a := range GeneralArticles {
		all = append(all, art{a, "", "Workspace"})
	}
	for i, x := range all {
		key := domain.Key(tenant, x.a.ID)
		g.labels.Issue[key] = x.issue
		g.labels.Kind[key] = domain.KindArticle
		g.stats.Articles++
		created := g.opt.Start.Add(time.Duration(i)*7*time.Second + time.Duration(g.rng.IntN(5000))*time.Millisecond)
		st := &domain.State{ID: x.a.ID, Title: x.a.Title, Body: articleBody(x.a, ""), Product: x.prod,
			Tags: slices.Clone(x.a.Tags), CreatedAt: created, UpdatedAt: created}
		env := domain.Envelope{Op: domain.OpCreate, TenantID: tenant, Kind: domain.KindArticle, EntityID: x.a.ID, Version: 1, After: st}
		g.emit(created, env)
		version := int64(1)
		at := created
		if g.rng.Float64() < g.opt.ArticleUpdateRate {
			at = at.Add(time.Duration(1+g.rng.IntN(int(g.opt.Span.Hours()))) * time.Hour)
			next := *st
			next.Body = articleBody(x.a, g.pick(articleNotes))
			next.UpdatedAt = at
			version++
			g.emit(at, domain.Envelope{Op: domain.OpUpdate, TenantID: tenant, Kind: domain.KindArticle, EntityID: x.a.ID,
				Version: version, Before: st, After: &next})
			st = &next
		}
		if x.issue == "" && g.rng.Float64() < 0.25 {
			at = at.Add(time.Duration(1+g.rng.IntN(48)) * time.Hour)
			version++
			g.labels.Deleted[key] = true
			g.emit(at, domain.Envelope{Op: domain.OpDelete, TenantID: tenant, Kind: domain.KindArticle, EntityID: x.a.ID,
				Version: version, Before: st})
		}
	}
}

func (g *gen) mood() string {
	switch r := g.rng.Float64(); {
	case r < 0.3:
		return "negative"
	case r < 0.8:
		return "neutral"
	}
	return "positive"
}

func (g *gen) pii(issue string) string {
	first, last := g.pick(firstNames), g.pick(lastNames)
	switch r := g.rng.IntN(4); {
	case issue == "double-charge" && r < 2:
		return "The card used was 4111 1111 1111 1111."
	case (issue == "webhook-signature" || issue == "api-rate-limited") && r < 2:
		return fmt.Sprintf("Our requests come from 203.0.113.%d.", 1+g.rng.IntN(250))
	case r == 0:
		return fmt.Sprintf("You can reach me at %s.%s@%s.", first, last, g.pick(domains))
	case r == 1:
		return fmt.Sprintf("Call me on +1 555 %03d %04d if that is easier.", g.rng.IntN(1000), g.rng.IntN(10000))
	default:
		return fmt.Sprintf("Please reply to %s@%s or call +44 20 7946 %04d.", first, g.pick(domains), g.rng.IntN(10000))
	}
}

func (g *gen) ticket(tenant, id string) {
	is := Issues[g.rng.IntN(len(Issues))]
	key := domain.Key(tenant, id)
	g.labels.Issue[key] = is.Key
	g.labels.Kind[key] = domain.KindTicket
	g.stats.Tickets++

	mood := g.mood()
	details := slices.Clone(is.Details)
	g.rng.Shuffle(len(details), func(i, j int) { details[i], details[j] = details[j], details[i] })
	parts := []string{g.pick(openers[mood])}
	parts = append(parts, details[:2+g.rng.IntN(2)]...)
	if g.rng.Float64() < 0.4 {
		parts = append(parts, fmt.Sprintf("Our workspace is %s-%d.", g.pick(workspaces), 10+g.rng.IntN(90)))
	}
	if g.rng.Float64() < 0.35 {
		parts = append(parts, g.pii(is.Key))
	}
	parts = append(parts, g.pick(closers[mood]))
	subject := g.pick(is.Subjects)
	priority := "normal"
	switch {
	case mood == "negative" && g.rng.Float64() < 0.5:
		subject = "URGENT: " + subject
		priority = "urgent"
	case mood == "negative":
		priority = "high"
	case g.rng.Float64() < 0.2:
		priority = "low"
	}

	created := g.opt.Start.Add(time.Hour + time.Duration(g.rng.Int64N(int64(g.opt.Span))))
	st := &domain.State{ID: id, Title: subject, Body: strings.Join(parts, " "), Product: is.Product,
		Status: "open", Priority: priority, Channel: g.pick(channels), CreatedAt: created, UpdatedAt: created}
	g.emit(created, domain.Envelope{Op: domain.OpCreate, TenantID: tenant, Kind: domain.KindTicket, EntityID: id, Version: 1, After: st})

	version := int64(1)
	at := created
	statuses := []string{"pending", "solved", "closed"}
	for u := range g.rng.IntN(g.opt.MaxUpdates + 1) {
		at = at.Add(time.Duration(5+g.rng.IntN(360)) * time.Minute)
		next := *st
		next.UpdatedAt = at
		switch r := g.rng.Float64(); {
		case r < 0.5 && u < len(statuses):
			next.Status = statuses[u]
		case r < 0.8:
			next.Body = st.Body + "\n\nUpdate: " + g.pick(is.FollowUp)
			next.Status = "open"
		default:
			if next.Priority != "urgent" {
				next.Priority = "high"
			}
		}
		version++
		g.emit(at, domain.Envelope{Op: domain.OpUpdate, TenantID: tenant, Kind: domain.KindTicket, EntityID: id,
			Version: version, Before: st, After: &next})
		st = &next
	}
	if g.rng.Float64() < g.opt.DeleteRate {
		at = at.Add(time.Duration(10+g.rng.IntN(600)) * time.Minute)
		version++
		g.labels.Deleted[key] = true
		g.emit(at, domain.Envelope{Op: domain.OpDelete, TenantID: tenant, Kind: domain.KindTicket, EntityID: id,
			Version: version, Before: st})
	}
}

// stale re-sends the version before env (a new event id, the old content), as
// an upstream that replays an old snapshot would.
func (g *gen) stale(env domain.Envelope) Event {
	old := domain.Envelope{SchemaVersion: 1, EventID: g.eventID(), Op: domain.OpUpdate, TenantID: env.TenantID,
		Kind: env.Kind, EntityID: env.EntityID, Version: env.Version - 1, Before: nil, After: env.Before,
		Source: env.Source, TsMS: env.TsMS}
	if old.Version == 1 {
		old.Op = domain.OpCreate
	}
	old.Source.TsMS = env.Before.UpdatedAt.UnixMilli()
	value, _ := json.Marshal(old)
	return Event{Key: old.Key(), Value: value, Headers: Headers(env.TenantID), Kind: KindStale}
}

// poison returns a record the pipeline must dead-letter without retrying.
func (g *gen) poison(ev Event, env domain.Envelope) Event {
	p := dup(ev, KindPoison)
	switch g.rng.IntN(3) {
	case 0: // not JSON
		p.Value = slices.Clone(ev.Value[:len(ev.Value)/2])
	case 1: // JSON that breaks the schema: no version, unknown op
		var m map[string]any
		_ = json.Unmarshal(ev.Value, &m)
		delete(m, "version")
		m["op"] = "x"
		m["event_id"] = g.eventID()
		p.Value, _ = json.Marshal(m)
	default: // valid value under another entity's key
		var m map[string]any
		_ = json.Unmarshal(ev.Value, &m)
		m["event_id"] = g.eventID()
		p.Value, _ = json.Marshal(m)
		p.Key = domain.Key(env.TenantID, "TCK-999999")
	}
	return p
}

// Restamp sets the source and event timestamps of a valid change event to
// now, so that lag is measured from when the record was produced. Records
// that do not decode are returned unchanged.
func Restamp(value []byte, now time.Time) []byte {
	var env domain.Envelope
	if err := json.Unmarshal(value, &env); err != nil || env.EventID == "" || env.Version == 0 {
		return value
	}
	env.Source.TsMS = now.UnixMilli()
	env.TsMS = now.UnixMilli()
	out, err := json.Marshal(env)
	if err != nil {
		return value
	}
	return out
}
