// Redaction of personal data: e-mail addresses, payment card numbers, IP
// addresses and phone numbers, in the common ways people write them.
//
// Author: Animesh Kumar Dubey

package textproc

import (
	"encoding/json"
	"net/netip"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

// PII types replaced by Redact.
const (
	PIIEmail = "email"
	PIICard  = "card"
	PIIIP    = "ip"
	PIIPhone = "phone"
)

// gap matches up to two separators inside a phone number: white space (no-break
// spaces included), dots and every kind of hyphen or dash.
const gap = `[\s\p{Z}\p{Cf}.\x{2010}-\x{2015}\x{2212}-]{0,2}`

var (
	// Latin, Greek and Cyrillic letters, so that Chinese or Japanese text written
	// right next to an address (they use no spaces) is kept.
	emailRE = regexp.MustCompile(`[\p{Latin}\p{Greek}\p{Cyrillic}\p{M}0-9._%+-]+@[\p{Latin}\p{Greek}\p{Cyrillic}\p{M}0-9-]+` +
		`(?:\.[\p{Latin}\p{Greek}\p{Cyrillic}\p{M}0-9-]+)*\.(?:xn--[a-zA-Z0-9-]+|[\p{Latin}\p{Greek}\p{Cyrillic}\p{M}]{2,})`)
	ipRE   = regexp.MustCompile(`\b(?:\d{1,3}\.){3}\d{1,3}\b`)
	ipv6RE = regexp.MustCompile(`[0-9A-Fa-f:.]*:[0-9A-Fa-f.]*:[0-9A-Fa-f:.]*`)
	// 3-3-4 (North America, and any bare ten digits), and 5-5 (Indian mobile numbers).
	phoneRE = regexp.MustCompile(`(?:\+\d{1,3}` + gap + `)?(?:(?:\(\d{3}\)|\b\d{3})` + gap + `\d{3}` + gap + `\d{4}|\b[6-9]\d{4}` + gap + `\d{5})\b`)
	// phoneShapeRE matches digits that are written like a phone number and nothing
	// else: with a plus, with brackets, or in groups of three, three and four.
	phoneShapeRE = regexp.MustCompile(`^(?:[+(]|\d{3}\D+\d{3}\D+\d{4}$)`)
	// orderRE matches the words that make any other ten digits an identifier, not a phone number.
	orderRE = regexp.MustCompile(`(?i)\b(?:order|invoice|ticket|case|ref|reference|transaction|txn|tracking|lsn)(?:[\s_-]+(?:number|no\.?|id))?(?:\s+is)?["\s:#=]*$`)
	// isoDateRE matches a date such as 2026-12-27, which is never part of a phone number.
	isoDateRE = regexp.MustCompile(`\b(?:19|20)\d{2}-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12]\d|3[01])\b`)
)

// Redact replaces e-mail addresses, payment card numbers (Luhn checked), IPv4
// and IPv6 addresses and phone numbers with [EMAIL], [CARD], [IP] and [PHONE],
// and counts the replacements by type. It runs in code before any text reaches
// a model, an embedding or the index, whatever the enrichment provider says.
// It knows formats, not meaning: the README lists what it does not find.
func Redact(text string) (string, map[string]int) {
	counts := map[string]int{}
	text = emailRE.ReplaceAllStringFunc(text, func(string) string { counts[PIIEmail]++; return "[EMAIL]" })
	text = redactCards(text, counts)
	text = redactIPv6(text, counts) // before IPv4: ::ffff:203.0.113.7 is one address
	text = ipRE.ReplaceAllStringFunc(text, func(m string) string {
		for _, part := range strings.Split(m, ".") {
			if len(part) > 1 && part[0] == '0' || atoi(part) > 255 {
				return m
			}
		}
		counts[PIIIP]++
		return "[IP]"
	})
	text = redactInternational(text, counts)
	text = replaceMatches(text, phoneRE, func(before, m, _ string) (string, bool) {
		if !phoneShapeRE.MatchString(m) && orderRE.MatchString(before) {
			return "", false
		}
		counts[PIIPhone]++
		return "[PHONE]", true
	})
	if len(counts) == 0 {
		counts = nil
	}
	return text, counts
}

// ContainsPII reports whether Redact would change text.
func ContainsPII(text string) bool {
	_, c := Redact(text)
	return len(c) > 0
}

// RedactJSON redacts a JSON document string by string, so that it stays valid
// JSON; text that is not JSON is redacted as a whole. Outside strings only card
// numbers are looked for: other bare numbers are timestamps and positions.
func RedactJSON(doc string) string {
	if !json.Valid([]byte(doc)) {
		out, _ := Redact(doc)
		return out
	}
	var b strings.Builder
	for len(doc) > 0 {
		i := strings.IndexByte(doc, '"')
		if i < 0 {
			i = len(doc)
		}
		b.WriteString(strings.ReplaceAll(redactCards(doc[:i], map[string]int{}), "[CARD]", `"[CARD]"`))
		if doc = doc[i:]; doc == "" {
			break
		}
		end := 1
		for doc[end] != '"' {
			if doc[end] == '\\' {
				end++
			}
			end++
		}
		lit := doc[:end+1]
		doc = doc[end+1:]
		var s string
		if json.Unmarshal([]byte(lit), &s) == nil {
			if clean, n := Redact(s); n != nil {
				if q, err := json.Marshal(clean); err == nil {
					lit = string(q)
				}
			}
		}
		b.WriteString(lit)
	}
	return b.String()
}

// replaceMatches is ReplaceAllStringFunc whose function also sees the text
// before and after the match and may decline.
func replaceMatches(text string, re *regexp.Regexp, fn func(before, m, after string) (string, bool)) string {
	var b strings.Builder
	last := 0
	for _, loc := range re.FindAllStringIndex(text, -1) {
		// 64 bytes of context are enough for the words that matter and keep this linear
		if r, ok := fn(text[max(last, loc[0]-64):loc[0]], text[loc[0]:loc[1]], text[loc[1]:]); ok {
			b.WriteString(text[last:loc[0]])
			b.WriteString(r)
			last = loc[1]
		}
	}
	return b.String() + text[last:]
}

// digit is one digit of a run: its value, its place in the text, and whether it
// starts or ends a written group ("4111 1111").
type digit struct {
	v          byte
	start, end int
	first      bool // no digit directly before it
	last       bool // no digit directly after it
	dotted     bool // the separator before it is a dot
}

// digitValue accepts ASCII and full-width digits.
func digitValue(r rune) (byte, bool) {
	switch {
	case r >= '0' && r <= '9':
		return byte(r - '0'), true
	case r >= '０' && r <= '９':
		return byte(r - '０'), true
	}
	return 0, false
}

// isGap reports whether r may stand between the groups of a number: white space
// (no-break spaces included), hyphens and dashes, and invisible characters.
func isGap(r rune) bool {
	return unicode.IsSpace(r) || unicode.In(r, unicode.Z, unicode.Pd, unicode.Cf) || r == '\u2212'
}

// digitRuns splits text into runs of digits that belong together: at most three
// spaces or dashes, or one dot, between two digits.
func digitRuns(text string) [][]digit {
	var runs [][]digit
	var cur []digit
	gaps, dots := 0, 0
	flush := func() {
		if len(cur) > 0 {
			cur[len(cur)-1].last = true
			runs = append(runs, cur)
			cur = nil
		}
		gaps, dots = 0, 0
	}
	for i, r := range text {
		if v, ok := digitValue(r); ok {
			d := digit{v: v, start: i, end: i + utf8.RuneLen(r), first: len(cur) == 0 || gaps+dots > 0, dotted: dots > 0}
			if d.first && len(cur) > 0 {
				cur[len(cur)-1].last = true
			}
			cur = append(cur, d)
			gaps, dots = 0, 0
			continue
		}
		if len(cur) == 0 {
			continue
		}
		switch {
		case r == '.' && gaps == 0 && dots == 0:
			dots++
		case isGap(r) && dots == 0 && gaps < 3:
			gaps++
		default:
			flush()
		}
	}
	flush()
	return runs
}

// redactCards replaces every stretch of 13 to 19 digits that starts and ends on
// a group border, is written with one kind of separator, begins like a card
// number and passes the Luhn check. Other numbers written next to the card (an
// order number, the expiry date) do not hide it.
func redactCards(text string, counts map[string]int) string {
	var b strings.Builder
	last := 0
	for _, run := range digitRuns(text) {
		if len(run) < 13 {
			continue
		}
		until := -1 // end (in the run) of the stretch being replaced
		for i := range run {
			if !run[i].first {
				continue
			}
			best := -1
			for j := i + 12; j < len(run) && j < i+19; j++ {
				if run[j].last && isCard(run[i:j+1]) {
					best = j
				}
			}
			if best <= until {
				continue
			}
			if i > until {
				counts[PIICard]++
				b.WriteString(text[last:run[i].start])
				b.WriteString("[CARD]")
			}
			until = best
			last = run[best].end
		}
	}
	return b.String() + text[last:]
}

func isCard(ds []digit) bool {
	// no payment card starts with 0, 7 or 9; one that starts with 1 has 15 digits
	// (thirteen digits that start with 1 are a time in milliseconds)
	switch ds[0].v {
	case 0, 7, 9:
		return false
	case 1:
		if len(ds) != 15 {
			return false
		}
	case 2:
		// 2200 to 2720 are in use, and 2131 with 15 digits; the rest are years and dates
		if p := 100*int(ds[1].v) + 10*int(ds[2].v) + int(ds[3].v); (p < 200 || p > 720) && !(p == 131 && len(ds) == 15) {
			return false
		}
	}
	// cards are written in groups of three digits or more (or digit by digit):
	// two digits on their own are a month, a day or an hour
	dotted, spaced, pair := false, false, false
	for i, d := range ds {
		if i > 0 && d.first {
			dotted, spaced = dotted || d.dotted, spaced || !d.dotted
		}
		pair = pair || i > 0 && ds[i-1].first && !d.first && d.last
	}
	if dotted && spaced || pair {
		return false
	}
	sum, double := 0, false
	for i := len(ds) - 1; i >= 0; i-- {
		d := int(ds[i].v)
		if double {
			if d *= 2; d > 9 {
				d -= 9
			}
		}
		sum += d
		double = !double
	}
	return sum%10 == 0
}

// redactIPv6 replaces IPv6 addresses. A candidate must stand alone (std::array
// is not one) and hold a digit.
func redactIPv6(text string, counts map[string]int) string {
	word := func(r rune) bool { return r == '_' || unicode.IsLetter(r) || unicode.IsDigit(r) }
	return replaceMatches(text, ipv6RE, func(before, m, after string) (string, bool) {
		prev, _ := utf8.DecodeLastRuneInString(before)
		next, _ := utf8.DecodeRuneInString(after)
		if before != "" && word(prev) || after != "" && word(next) || !strings.ContainsAny(m, "0123456789") {
			return "", false
		}
		// punctuation around the address is not part of it
		addr, tail := m, ""
		for {
			if ip, err := netip.ParseAddr(addr); err == nil && ip.Is6() {
				counts[PIIIP]++
				return "[IP]" + tail, true
			}
			if addr == "" || addr[len(addr)-1] != '.' && addr[len(addr)-1] != ':' {
				return "", false
			}
			addr, tail = addr[:len(addr)-1], addr[len(addr)-1:]+tail
		}
	})
}

// redactInternational replaces phone numbers written with a plus and the country
// code: 8 to 15 digits with spaces, dots, dashes, slashes or brackets between them.
func redactInternational(text string, counts map[string]int) string {
	var b strings.Builder
	last := 0
	dates := isoDateRE.FindAllStringIndex(text, -1)
	for i := 0; i < len(text); i++ {
		if text[i] != '+' {
			continue
		}
		for len(dates) > 0 && dates[0][0] <= i {
			dates = dates[1:]
		}
		stop := len(text)
		if len(dates) > 0 {
			stop = dates[0][0]
		}
		n, end, gaps, groupStart := 0, 0, 0, 0
		done := i + 1
	scan:
		for j, r := range text[i+1 : stop] {
			at := i + 1 + j
			_, isDigit := digitValue(r)
			switch {
			case isDigit && n == 0 && (r == '0' || r == '０'):
				break scan // country codes do not start with 0
			case isDigit:
				if gaps > 0 {
					groupStart = end
				}
				if n++; n > 15 {
					end = groupStart // the last group does not belong to the number
					break scan
				}
				gaps, end = 0, at+utf8.RuneLen(r)
				done = end
			case n > 0 && gaps < 3 && (isGap(r) || strings.ContainsRune(".()/", r)):
				gaps++
			default:
				break scan
			}
		}
		if n >= 8 && end > 0 {
			counts[PIIPhone]++
			b.WriteString(text[last:i])
			b.WriteString("[PHONE]")
			last = end
			i = end - 1
		} else {
			i = done - 1
		}
	}
	return b.String() + text[last:]
}

func atoi(s string) int {
	n := 0
	for _, c := range s {
		n = n*10 + int(c-'0')
	}
	return n
}
