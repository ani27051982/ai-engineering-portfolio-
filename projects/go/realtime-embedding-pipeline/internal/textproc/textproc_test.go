// Tests for text helpers: PII redaction, tokenizing with stopwords and
// stemming, and sentence splits.
//
// Author: Animesh Kumar Dubey

package textproc

import (
	"strings"
	"testing"
)

func TestRedactReplacesAndCounts(t *testing.T) {
	in := "Mail jo.doe@example.com or call +1 555 010 2233; card 4111 1111 1111 1111 from 203.0.113.7."
	out, c := Redact(in)
	for _, leak := range []string{"jo.doe", "4111", "203.0.113", "555 010"} {
		if strings.Contains(out, leak) {
			t.Errorf("%q leaked: %q", leak, out)
		}
	}
	if c[PIIEmail] != 1 || c[PIICard] != 1 || c[PIIIP] != 1 || c[PIIPhone] != 1 {
		t.Fatalf("counts %v", c)
	}
}

func TestRedactKeepsNonPII(t *testing.T) {
	for _, s := range []string{
		"Order 1234 5678 9012 3456 failed", // fails the Luhn check
		"Version 1.2.3.4000 is out",        // not an IPv4 address
		"Export took 30 seconds",
	} {
		if out, c := Redact(s); c != nil || out != s {
			t.Errorf("%q changed to %q (%v)", s, out, c)
		}
	}
	if ContainsPII("nothing here") {
		t.Error("false positive")
	}
}

func TestTokensDropStopwordsAndStem(t *testing.T) {
	got := Tokens("The invoices were charged twice")
	if strings.Join(got, " ") == "" || contains(got, "the") {
		t.Fatalf("tokens %v", got)
	}
	if Stem("charges") != Stem("charged") {
		t.Errorf("stem %q vs %q", Stem("charges"), Stem("charged"))
	}
}

func contains(xs []string, x string) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}

func TestSentencesAndTruncate(t *testing.T) {
	s := Sentences("First one. Second one!\nThird line")
	if len(s) != 3 {
		t.Fatalf("sentences %q", s)
	}
	if got := Truncate("short", 10); got != "short" {
		t.Fatal(got)
	}
	if got := Truncate("a long sentence that will be cut", 12); len([]rune(got)) > 15 || !strings.HasSuffix(got, "...") {
		t.Fatalf("truncate %q", got)
	}
	if EstimateTokens("") > 1 || EstimateTokens("four words right here") < 4 {
		t.Fatal("token estimate")
	}
}
