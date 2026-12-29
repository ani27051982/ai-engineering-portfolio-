// Tests for redaction: the common ways to write cards, phone numbers, IP and
// mail addresses, numbers that must be kept, and JSON payloads.
//
// Author: Animesh Kumar Dubey

package textproc

import (
	"encoding/json"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestRedactFindsTheCommonWaysToWriteEachType(t *testing.T) {
	for in, want := range map[string]string{
		// cards next to other numbers, and with other separators
		"pay 4111 1111 1111 1111 12/27 now":       "pay [CARD] 12/27 now",
		"order 1234 4111 1111 1111 1111":          "order 1234 [CARD]",
		"4111 1111 1111 1111 2027":                "[CARD] 2027",
		"4111\u00a01111\u00a01111\u00a01111 ok":   "[CARD] ok",
		"4111.1111.1111.1111.":                    "[CARD].",
		"card4111111111111111":                    "card[CARD]",
		"4111\u20111111\u20111111\u20111111":      "[CARD]",
		"4111 - 1111 - 1111 - 1111":               "[CARD]",
		"amex 3782 822463 10005!":                 "amex [CARD]!",
		"two: 4111111111111111, 5500000000000004": "two: [CARD], [CARD]",
		"４１１１ １１１１ １１１１ １１１１":                     "[CARD]",
		// phone numbers of other countries
		"call +91 98765 43210":        "call [PHONE]",
		"call +44 20 7946 0958 today": "call [PHONE] today",
		"call +49 30 901820":          "call [PHONE]",
		"call +49 (0)30/901820":       "call [PHONE]",
		"call 98765 43210":            "call [PHONE]",
		"call (555) 010-2233":         "call [PHONE]",
		"call 555\u00a0010\u00a02233": "call [PHONE]",
		"call 9876543210":             "call [PHONE]",
		// IP addresses
		"from 2001:db8::8a2e:370:7334.":           "from [IP].",
		"from [2001:db8:0:0:0:0:0:1]:443":         "from [[IP]]:443",
		"from ::ffff:203.0.113.7: refused":        "from [IP]: refused",
		"from 203.0.113.7 and fe80::1%eth0 twice": "from [IP] and [IP]%eth0 twice",
		// mail addresses
		"mail user@bücher.example":        "mail [EMAIL]",
		"mail jürgen@example.com":         "mail [EMAIL]",
		"mail иван@почта.рф":              "mail [EMAIL]",
		"mail user@xn--bcher-kva.example": "mail [EMAIL]",
		"请联系user@example.com谢谢":           "请联系[EMAIL]谢谢",
		// next to a date, and after a word that is about something else
		"call +49 30 901820 2026-12-27":   "call [PHONE] 2026-12-27",
		"mastercard 2223 0000 4841 0010":  "mastercard [CARD]",
		"4 1 1 1 1 1 1 1 1 1 1 1 1 1 1 1": "[CARD]",
		"my order (555) 010-2233":         "my order [PHONE]",
		"re ticket 555-010-2233":          "re ticket [PHONE]",
	} {
		if got, n := Redact(in); got != want || len(n) == 0 {
			t.Errorf("%q\n got  %q (%v)\n want %q", in, got, n, want)
		}
	}
}

func TestRedactKeepsNumbersThatAreNotPersonal(t *testing.T) {
	for _, s := range []string{
		"order 9876543210 is late",
		"Invoice no. 9876543210",
		"std::vector<int> a::b",
		"at 12:30:45 or 2026-12-27 10:00:00",
		"1793779200000 ms",               // a time in milliseconds
		"4111 1111 1111 1112",            // fails the Luhn check
		"2024 2025 2026 2027 2028",       // years
		"+5 degrees, +100 of 200, C++17", // plus signs
		"52.50 13.75 14.25 15.50",        // prices
		"years 2002 2003 2004 2005 2006 2007",
		"from 2021-05-25 - 2026-11-15", // the digits pass the Luhn check, like those below
		"from 2022-08-17 2021-12-20",
		"23-01-2021 24-03-2024",
		"20240402 062440",
		"46108208 2026-11-07",
		"at GMT+2 2026-12-27 10:00", // an offset before a date
		"order 402-1234567-1234567",
		"order 98765-43210",
		"order_id=9876543210, order number is 9876543210",
	} {
		if out, c := Redact(s); c != nil || out != s {
			t.Errorf("%q changed to %q (%v)", s, out, c)
		}
	}
}

func TestRedactJSONKeepsTheDocumentValid(t *testing.T) {
	in := `{"ts_ms":1793779200000,"lsn":9876543210,"after":{"body":"line\nuser@example.com \"q\" \\","n":4111111111111111},"tags":["+91 98765 43210"]}`
	out := RedactJSON(in)
	want := `{"ts_ms":1793779200000,"lsn":9876543210,"after":{"body":"line\n[EMAIL] \"q\" \\","n":"[CARD]"},"tags":["[PHONE]"]}`
	if out != want || !json.Valid([]byte(out)) {
		t.Fatalf("got  %s\nwant %s", out, want)
	}
	if clean := RedactJSON(`{"body":"user@example.com"}`); !json.Valid([]byte(clean)) || strings.Contains(clean, "example") {
		t.Fatal(clean)
	}
	if got := RedactJSON(`{"body":"user@example.com`); got != `{"body":"[EMAIL]` {
		t.Fatalf("not JSON: %s", got)
	}
}

func TestCutBytesKeepsWholeCharacters(t *testing.T) {
	if got := CutBytes("aé", 2); got != "a" || !utf8.ValidString(got) {
		t.Fatalf("%q", got)
	}
	if CutBytes("abc", 3) != "abc" || CutBytes("abc", 2) != "ab" {
		t.Fatal("ascii")
	}
}
