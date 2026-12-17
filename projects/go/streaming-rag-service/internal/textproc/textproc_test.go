// Tests for text utilities: word splitting, stopwords, stemming, token
// estimates and sentence spans.
//
// Author: Animesh Kumar Dubey

package textproc

import (
	"slices"
	"testing"
)

func TestWordsLowercasesAndSplits(t *testing.T) {
	got := Words("Don't deploy SEV1 fixes on Friday, 15:00 UTC!")
	want := []string{"dont", "deploy", "sev1", "fixes", "on", "friday", "15", "00", "utc"}
	if !slices.Equal(got, want) {
		t.Fatalf("Words = %q, want %q", got, want)
	}
}

func TestTokensDropStopwordsAndStem(t *testing.T) {
	got := Tokens("How are the retries of failed deliveries scheduled?")
	want := []string{"retry", "fail", "delivery", "schedul"}
	if !slices.Equal(got, want) {
		t.Fatalf("Tokens = %q, want %q", got, want)
	}
	if u := UniqueTokens("pages page paging pages"); !slices.Equal(u, []string{"page", "pag"}) {
		t.Fatalf("UniqueTokens = %q", u)
	}
}

func TestStem(t *testing.T) {
	cases := map[string]string{
		"policies": "policy", "classes": "class", "status": "status", "analysis": "analysis",
		"running": "run", "rolled": "roll", "quickly": "quick", "batches": "batch",
		"tokens": "token", "sev": "sev", "deployed": "deploy",
	}
	for in, want := range cases {
		if got := Stem(in); got != want {
			t.Errorf("Stem(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestEstimateTokens(t *testing.T) {
	if EstimateTokens("") != 0 {
		t.Fatal("empty text has tokens")
	}
	// 12 words, 59 chars: max(ceil(59/4)=15, round(12*4/3)=16) = 16
	if got := EstimateTokens("one two three four five six seven eight nine ten eleven twelve"); got != 16 {
		t.Fatalf("EstimateTokens = %d", got)
	}
}

func sentences(text string) []string {
	var out []string
	for _, s := range SentenceSpans(text) {
		out = append(out, text[s.Start:s.End])
	}
	return out
}

func TestSentenceSpansKeepCitationsWithTheirSentence(t *testing.T) {
	got := sentences("Leave is 28 days [1]. Carry-over is five days. [2] [3] Ask HR, e.g. by email? Yes!")
	want := []string{"Leave is 28 days [1].", "Carry-over is five days. [2] [3]", "Ask HR, e.g. by email?", "Yes!"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %q\nwant %q", got, want)
	}
}

func TestSentenceSpansSplitOnNewlinesAndKeepDecimals(t *testing.T) {
	got := sentences("Availability is 99.9 percent\nVersion 4.2 shipped.  ")
	want := []string{"Availability is 99.9 percent", "Version 4.2 shipped."}
	if !slices.Equal(got, want) {
		t.Fatalf("got %q", got)
	}
}
