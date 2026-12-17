// Author: Animesh Kumar Dubey

// Package eval measures retrieval and answer quality against a labelled set of
// questions.
//
// Relevance is labelled per unit: a document id plus its top-level section
// ("eng-oncall#Paging"), or a bare document id for "anywhere in this document".
// Retrieval returns chunks; a ranking of chunks is collapsed into a ranking of
// units (first occurrence wins) before scoring, so a section split into three
// chunks cannot fill the top three places on its own.
package eval

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/guard"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/rag"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/retrieve"
)

// Question is one labelled question.
type Question struct {
	ID       string   `json:"id"`
	Question string   `json:"question"`
	Category string   `json:"category"`
	Relevant []string `json:"relevant"` // units; empty means unanswerable
}

// Answerable reports whether the question has relevant units.
func (q Question) Answerable() bool { return len(q.Relevant) > 0 }

// Dataset is a labelled question set.
type Dataset struct {
	Name      string     `json:"name"`
	Questions []Question `json:"questions"`
}

// LoadDataset reads and checks a dataset file.
func LoadDataset(path string) (Dataset, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return Dataset{}, err
	}
	var d Dataset
	if err := json.Unmarshal(b, &d); err != nil {
		return Dataset{}, fmt.Errorf("%s: %w", path, err)
	}
	seen := map[string]bool{}
	for i, q := range d.Questions {
		if q.ID == "" || strings.TrimSpace(q.Question) == "" {
			return Dataset{}, fmt.Errorf("%s: question %d needs id and question", path, i)
		}
		if seen[q.ID] {
			return Dataset{}, fmt.Errorf("%s: duplicate question id %q", path, q.ID)
		}
		seen[q.ID] = true
	}
	return d, nil
}

// CheckLabels reports labels that point at no known unit, given the units of
// the indexed corpus. A typo in a label otherwise reads as a retrieval miss.
func CheckLabels(d Dataset, units map[string]bool) error {
	var bad []string
	for _, q := range d.Questions {
		for _, u := range q.Relevant {
			if !units[u] {
				bad = append(bad, q.ID+": "+u)
			}
		}
	}
	if len(bad) > 0 {
		return fmt.Errorf("labels match no indexed document or section: %s", strings.Join(bad, "; "))
	}
	return nil
}

// UnitsOf lists the units (doc and doc#section) a set of chunks covers.
func UnitsOf(chunks []domain.Chunk) map[string]bool {
	u := map[string]bool{}
	for _, c := range chunks {
		u[c.DocID] = true
		u[Unit(c)] = true
	}
	return u
}

// Unit is the doc#top-level-section key of a chunk.
func Unit(c domain.Chunk) string {
	if len(c.HeadingPath) == 0 {
		return c.DocID
	}
	return c.DocID + "#" + c.HeadingPath[0]
}

// matches reports whether a ranked unit satisfies a label: a doc label matches
// any of its sections.
func matches(label, unit string) bool {
	if label == unit {
		return true
	}
	return !strings.Contains(label, "#") && strings.HasPrefix(unit, label+"#")
}

// Collapse turns ranked chunk hits into ranked distinct units.
func Collapse(hits []domain.Hit) []string {
	var out []string
	seen := map[string]bool{}
	for _, h := range hits {
		u := Unit(h.Chunk)
		if !seen[u] {
			seen[u] = true
			out = append(out, u)
		}
	}
	return out
}

// relevantAt returns, for each ranked unit, whether it satisfies a label not
// already satisfied by an earlier unit (so a doc label counts once).
func relevantAt(ranked, labels []string) []bool {
	used := make([]bool, len(labels))
	rel := make([]bool, len(ranked))
	for i, u := range ranked {
		for j, l := range labels {
			if !used[j] && matches(l, u) {
				used[j], rel[i] = true, true
				break
			}
		}
	}
	return rel
}

// RecallAt is the fraction of labels satisfied in the top k units.
func RecallAt(ranked, labels []string, k int) float64 {
	if len(labels) == 0 {
		return 0
	}
	n := 0
	for _, r := range relevantAt(ranked[:min(k, len(ranked))], labels) {
		if r {
			n++
		}
	}
	return float64(n) / float64(len(labels))
}

// MRR is the reciprocal rank of the first relevant unit within the top k.
func MRR(ranked, labels []string, k int) float64 {
	for i, r := range relevantAt(ranked[:min(k, len(ranked))], labels) {
		if r {
			return 1 / float64(i+1)
		}
	}
	return 0
}

// NDCG is binary-relevance nDCG at k.
func NDCG(ranked, labels []string, k int) float64 {
	if len(labels) == 0 {
		return 0
	}
	var dcg float64
	for i, r := range relevantAt(ranked[:min(k, len(ranked))], labels) {
		if r {
			dcg += 1 / math.Log2(float64(i+2))
		}
	}
	var ideal float64
	for i := range min(k, len(labels)) {
		ideal += 1 / math.Log2(float64(i+2))
	}
	return dcg / ideal
}

// RetrievalConfig is one retrieval setting to evaluate.
type RetrievalConfig struct {
	Name string
	Mode retrieve.Mode
	MMR  bool
}

// DefaultConfigs are the settings in the report.
func DefaultConfigs() []RetrievalConfig {
	return []RetrievalConfig{
		{Name: "bm25", Mode: retrieve.Keyword},
		{Name: "vector", Mode: retrieve.Vector},
		{Name: "hybrid", Mode: retrieve.Hybrid},
		{Name: "hybrid+mmr", Mode: retrieve.Hybrid, MMR: true},
	}
}

// RetrievalScores are averages over the answerable questions.
type RetrievalScores struct {
	Name         string   `json:"name"`
	Questions    int      `json:"questions"`
	RecallAt1    float64  `json:"recall_at_1"`
	RecallAt3    float64  `json:"recall_at_3"`
	RecallAt5    float64  `json:"recall_at_5"`
	RecallAt10   float64  `json:"recall_at_10"`
	MRR          float64  `json:"mrr_at_10"`
	NDCG10       float64  `json:"ndcg_at_10"`
	DocRecallAt5 float64  `json:"doc_recall_at_5"`
	P50Micros    int64    `json:"latency_p50_us"`
	P95Micros    int64    `json:"latency_p95_us"`
	Misses       []string `json:"misses_at_5,omitempty"`
}

// AnswerScores summarise the end-to-end answers.
type AnswerScores struct {
	Generator string `json:"generator"`
	Mode      string `json:"mode"`
	// Answerable questions answered (not refused), and refusals of them.
	Answerable     int     `json:"answerable"`
	Answered       int     `json:"answered"`
	FalseRefusals  int     `json:"false_refusals"`
	AnswerRate     float64 `json:"answer_rate"`
	Unanswerable   int     `json:"unanswerable"`
	CorrectRefusal int     `json:"correct_refusals"`
	// RefusalAccuracy is the share of unanswerable questions refused.
	RefusalAccuracy float64 `json:"refusal_accuracy"`
	// CitationValidity is kept / generated sentences, over answered questions:
	// the share of generated sentences that carried a valid citation.
	CitationValidity float64 `json:"citation_validity"`
	// CitationPrecision is the share of citations pointing at a labelled
	// document, over answered answerable questions.
	CitationPrecision float64 `json:"citation_precision"`
	// GroundedAnswers is the share of answered answerable questions whose every
	// citation points at a labelled document.
	GroundedAnswers  float64  `json:"grounded_answers"`
	SentencesKept    int      `json:"sentences_kept"`
	SentencesDropped int      `json:"sentences_dropped"`
	P50Micros        int64    `json:"latency_p50_us"`
	P95Micros        int64    `json:"latency_p95_us"`
	Wrong            []string `json:"wrong,omitempty"`
}

// Report is the JSON written by `ragsvc eval`.
type Report struct {
	Dataset     string            `json:"dataset"`
	Questions   int               `json:"questions"`
	Answerable  int               `json:"answerable"`
	Documents   int               `json:"documents"`
	Chunks      int               `json:"chunks"`
	Embedder    string            `json:"embedder"`
	Store       string            `json:"store"`
	GeneratedAt time.Time         `json:"generated_at"`
	Retrieval   []RetrievalScores `json:"retrieval"`
	Answers     *AnswerScores     `json:"answers,omitempty"`
}

// Runner runs an evaluation against one tenant of a service.
type Runner struct {
	Svc    *rag.Service
	Tenant string
	K      int // retrieval depth scored (default 10)
}

func percentile(xs []time.Duration, p float64) int64 {
	if len(xs) == 0 {
		return 0
	}
	s := slices.Clone(xs)
	slices.Sort(s)
	i := int(math.Ceil(p*float64(len(s)))) - 1
	return s[max(i, 0)].Microseconds()
}

func mean(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	var t float64
	for _, x := range xs {
		t += x
	}
	return t / float64(len(xs))
}

func round4(f float64) float64 { return math.Round(f*10000) / 10000 }

// Retrieval scores one configuration.
func (r *Runner) Retrieval(ctx context.Context, d Dataset, c RetrievalConfig) (RetrievalScores, error) {
	k := r.K
	if k <= 0 {
		k = 10
	}
	var r1, r3, r5, r10, mrr, ndcg, doc5 []float64
	var lat []time.Duration
	var misses []string
	for _, q := range d.Questions {
		if !q.Answerable() {
			continue
		}
		t := time.Now()
		res, err := r.Svc.Retriever.Search(ctx, retrieve.Query{Tenant: r.Tenant, Text: q.Question, K: k, Mode: c.Mode, MMR: c.MMR})
		if err != nil {
			return RetrievalScores{}, fmt.Errorf("%s: %w", q.ID, err)
		}
		lat = append(lat, time.Since(t))
		ranked := Collapse(res.Hits)
		r1 = append(r1, RecallAt(ranked, q.Relevant, 1))
		r3 = append(r3, RecallAt(ranked, q.Relevant, 3))
		r5 = append(r5, RecallAt(ranked, q.Relevant, 5))
		r10 = append(r10, RecallAt(ranked, q.Relevant, 10))
		mrr = append(mrr, MRR(ranked, q.Relevant, 10))
		ndcg = append(ndcg, NDCG(ranked, q.Relevant, 10))
		doc5 = append(doc5, docRecall(res.Hits, q.Relevant, 5))
		if RecallAt(ranked, q.Relevant, 5) < 1 {
			misses = append(misses, q.ID)
		}
	}
	return RetrievalScores{
		Name: c.Name, Questions: len(r1),
		RecallAt1: round4(mean(r1)), RecallAt3: round4(mean(r3)), RecallAt5: round4(mean(r5)), RecallAt10: round4(mean(r10)),
		MRR: round4(mean(mrr)), NDCG10: round4(mean(ndcg)), DocRecallAt5: round4(mean(doc5)),
		P50Micros: percentile(lat, 0.5), P95Micros: percentile(lat, 0.95), Misses: misses,
	}, nil
}

func labelDocs(labels []string) []string {
	var docs []string
	for _, l := range labels {
		d, _, _ := strings.Cut(l, "#")
		if !slices.Contains(docs, d) {
			docs = append(docs, d)
		}
	}
	return docs
}

// docRecall is recall@k over distinct documents.
func docRecall(hits []domain.Hit, labels []string, k int) float64 {
	want := labelDocs(labels)
	var ranked []string
	for _, h := range hits {
		if !slices.Contains(ranked, h.Chunk.DocID) {
			ranked = append(ranked, h.Chunk.DocID)
		}
	}
	return RecallAt(ranked, want, k)
}

// Answers runs every question through Ask, with the cache bypassed.
func (r *Runner) Answers(ctx context.Context, d Dataset, mode string) (AnswerScores, error) {
	s := AnswerScores{Generator: r.Svc.Generator.Name(), Mode: mode}
	var lat []time.Duration
	var precision, grounded []float64
	for _, q := range d.Questions {
		t := time.Now()
		res, err := r.Svc.Ask(ctx, r.Tenant, rag.AskRequest{Question: q.Question, Mode: mode, NoCache: true}, nil)
		if err != nil {
			return s, fmt.Errorf("%s: %w", q.ID, err)
		}
		lat = append(lat, time.Since(t))
		kept := len(guard.ParseSentences(res.Answer, len(res.Sources)))
		if res.Refused {
			kept = 0
		}
		s.SentencesKept += kept
		s.SentencesDropped += len(res.Dropped)
		if !q.Answerable() {
			s.Unanswerable++
			if res.Refused {
				s.CorrectRefusal++
			} else {
				s.Wrong = append(s.Wrong, q.ID+": answered an unanswerable question")
			}
			continue
		}
		s.Answerable++
		if res.Refused {
			s.FalseRefusals++
			s.Wrong = append(s.Wrong, q.ID+": refused ("+res.Reason+")")
			continue
		}
		s.Answered++
		want := labelDocs(q.Relevant)
		good := 0
		for _, c := range res.Citations {
			if slices.Contains(want, c.DocID) {
				good++
			}
		}
		if len(res.Citations) > 0 {
			precision = append(precision, float64(good)/float64(len(res.Citations)))
			if good == len(res.Citations) {
				grounded = append(grounded, 1)
			} else {
				grounded = append(grounded, 0)
				s.Wrong = append(s.Wrong, q.ID+": cites a document outside its labels")
			}
		}
	}
	if s.Answerable > 0 {
		s.AnswerRate = round4(float64(s.Answered) / float64(s.Answerable))
	}
	if s.Unanswerable > 0 {
		s.RefusalAccuracy = round4(float64(s.CorrectRefusal) / float64(s.Unanswerable))
	}
	if total := s.SentencesKept + s.SentencesDropped; total > 0 {
		s.CitationValidity = round4(float64(s.SentencesKept) / float64(total))
	}
	s.CitationPrecision = round4(mean(precision))
	s.GroundedAnswers = round4(mean(grounded))
	s.P50Micros, s.P95Micros = percentile(lat, 0.5), percentile(lat, 0.95)
	return s, nil
}

// WriteTable prints a report as aligned plain text.
func WriteTable(w io.Writer, rep Report) {
	fmt.Fprintf(w, "dataset %s: %d questions (%d answerable), %d documents, %d chunks, embedder %s, store %s\n\n",
		rep.Dataset, rep.Questions, rep.Answerable, rep.Documents, rep.Chunks, rep.Embedder, rep.Store)
	fmt.Fprintf(w, "%-11s %6s %6s %6s %6s %7s %8s %8s %9s\n", "retrieval", "R@1", "R@3", "R@5", "R@10", "MRR@10", "nDCG@10", "docR@5", "p50(us)")
	for _, r := range rep.Retrieval {
		fmt.Fprintf(w, "%-11s %6.3f %6.3f %6.3f %6.3f %7.3f %8.3f %8.3f %9d\n",
			r.Name, r.RecallAt1, r.RecallAt3, r.RecallAt5, r.RecallAt10, r.MRR, r.NDCG10, r.DocRecallAt5, r.P50Micros)
	}
	if a := rep.Answers; a != nil {
		fmt.Fprintf(w, "\nanswers (%s, %s retrieval)\n", a.Generator, a.Mode)
		fmt.Fprintf(w, "  answered %d/%d answerable (%.3f), refused %d/%d unanswerable (%.3f)\n",
			a.Answered, a.Answerable, a.AnswerRate, a.CorrectRefusal, a.Unanswerable, a.RefusalAccuracy)
		fmt.Fprintf(w, "  citation validity %.3f (%d kept, %d dropped), citation precision %.3f, grounded answers %.3f\n",
			a.CitationValidity, a.SentencesKept, a.SentencesDropped, a.CitationPrecision, a.GroundedAnswers)
		fmt.Fprintf(w, "  latency p50 %dus p95 %dus\n", a.P50Micros, a.P95Micros)
	}
}
