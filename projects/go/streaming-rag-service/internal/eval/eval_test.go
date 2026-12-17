// Tests for retrieval evaluation: ranking metrics, unit collapsing, dataset
// loading and percentiles.
//
// Author: Animesh Kumar Dubey

package eval

import (
	"bytes"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/domain"
)

func near(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

func TestRankingMetrics(t *testing.T) {
	ranked := []string{"a#x", "b#y", "c#z", "d"}
	cases := []struct {
		labels            []string
		k                 int
		recall, mrr, ndcg float64
	}{
		{[]string{"a#x"}, 3, 1, 1, 1},
		{[]string{"c#z"}, 3, 1, 1.0 / 3, 1 / math.Log2(4)},
		{[]string{"c#z"}, 2, 0, 0, 0},
		{[]string{"b#y", "d"}, 4, 1, 0.5, (1/math.Log2(3) + 1/math.Log2(5)) / (1 + 1/math.Log2(3))},
		{[]string{"b#y", "missing#q"}, 4, 0.5, 0.5, (1 / math.Log2(3)) / (1 + 1/math.Log2(3))},
		// A document label is satisfied by any of its sections, but only once.
		{[]string{"a"}, 4, 1, 1, 1},
		{[]string{}, 4, 0, 0, 0},
	}
	for i, c := range cases {
		if r := RecallAt(ranked, c.labels, c.k); !near(r, c.recall) {
			t.Errorf("%d recall %v want %v", i, r, c.recall)
		}
		if m := MRR(ranked, c.labels, c.k); !near(m, c.mrr) {
			t.Errorf("%d mrr %v want %v", i, m, c.mrr)
		}
		if n := NDCG(ranked, c.labels, c.k); !near(n, c.ndcg) {
			t.Errorf("%d ndcg %v want %v", i, n, c.ndcg)
		}
	}
	// k larger than the ranking is fine.
	if RecallAt(ranked[:1], []string{"a#x"}, 10) != 1 {
		t.Error("short ranking")
	}
}

func TestUnitsAndCollapse(t *testing.T) {
	c := func(doc string, ord int, path ...string) domain.Chunk {
		return domain.Chunk{DocID: doc, Ord: ord, HeadingPath: path}
	}
	hits := []domain.Hit{
		{Chunk: c("a", 0, "Intro")}, {Chunk: c("a", 1, "Intro", "Detail")}, {Chunk: c("b", 0)}, {Chunk: c("a", 2, "Rules")},
	}
	got := strings.Join(Collapse(hits), ",")
	if got != "a#Intro,b,a#Rules" {
		t.Fatalf("collapse: %s", got)
	}
	units := UnitsOf([]domain.Chunk{c("a", 0, "Intro"), c("b", 0)})
	for _, u := range []string{"a", "a#Intro", "b"} {
		if !units[u] {
			t.Errorf("unit %s missing", u)
		}
	}
	d := Dataset{Questions: []Question{{ID: "q1", Relevant: []string{"a#Intro"}}, {ID: "q2", Relevant: []string{"a#Nope", "c"}}}}
	err := CheckLabels(d, units)
	if err == nil || !strings.Contains(err.Error(), "q2: a#Nope") || !strings.Contains(err.Error(), "q2: c") || strings.Contains(err.Error(), "q1") {
		t.Fatalf("check labels: %v", err)
	}
	if docRecall(hits, []string{"b#x", "c"}, 3) != 0.5 {
		t.Fatal("doc recall")
	}
}

func TestLoadDataset(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	good := write("good.json", `{"name":"t","questions":[{"id":"q1","question":"a?","relevant":["d#s"]},{"id":"u1","question":"b?","relevant":[]}]}`)
	d, err := LoadDataset(good)
	if err != nil || len(d.Questions) != 2 || !d.Questions[0].Answerable() || d.Questions[1].Answerable() {
		t.Fatalf("good: %+v %v", d, err)
	}
	for name, body := range map[string]string{
		"dup.json":     `{"questions":[{"id":"q","question":"a"},{"id":"q","question":"b"}]}`,
		"empty.json":   `{"questions":[{"id":"q","question":" "}]}`,
		"invalid.json": `{"questions":`,
	} {
		if _, err := LoadDataset(write(name, body)); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	if _, err := LoadDataset(filepath.Join(dir, "missing.json")); err == nil {
		t.Error("missing file accepted")
	}
}

func TestShippedDatasetIsWellFormed(t *testing.T) {
	d, err := LoadDataset("../../data/eval/questions.json")
	if err != nil {
		t.Fatal(err)
	}
	var answerable, unanswerable int
	for _, q := range d.Questions {
		if q.Answerable() {
			answerable++
		} else {
			unanswerable++
		}
	}
	if answerable < 40 || unanswerable < 5 {
		t.Fatalf("answerable %d unanswerable %d", answerable, unanswerable)
	}
}

func TestPercentileAndTable(t *testing.T) {
	if percentile(nil, 0.5) != 0 {
		t.Fatal("empty percentile")
	}
	rep := Report{Dataset: "t", Questions: 2, Answerable: 1, Documents: 1, Chunks: 3, Embedder: "e", Store: "memory",
		Retrieval: []RetrievalScores{{Name: "bm25", RecallAt5: 1, MRR: 0.5}},
		Answers:   &AnswerScores{Generator: "g", Mode: "hybrid", Answerable: 1, Answered: 1, AnswerRate: 1, CitationValidity: 1}}
	var buf bytes.Buffer
	WriteTable(&buf, rep)
	out := buf.String()
	if !strings.Contains(out, "bm25") || !strings.Contains(out, "1.000") {
		t.Fatalf("table:\n%s", out)
	}
}
