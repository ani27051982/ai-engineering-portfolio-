// Author: Animesh Kumar Dubey

//! Check digits and format rules that turn a pattern match into a finding: Luhn for
//! payment cards, ISO 13616 mod-97 for IBANs, Verhoeff for Aadhaar numbers, and the
//! issuance rules of US Social Security numbers and Indian PANs. A regex alone flags
//! every 16-digit order number; these checks are what keep precision up.

/// Luhn (mod 10) check over the digits of `s`; other characters are ignored.
pub fn luhn_valid(s: &str) -> bool {
    let digits: Vec<u32> = s.chars().filter_map(|c| c.to_digit(10)).collect();
    if digits.len() < 2 {
        return false;
    }
    let sum: u32 = digits
        .iter()
        .rev()
        .enumerate()
        .map(|(i, &d)| {
            if i % 2 == 1 {
                let x = d * 2;
                if x > 9 { x - 9 } else { x }
            } else {
                d
            }
        })
        .sum();
    sum.is_multiple_of(10)
}

/// Issuer prefixes and lengths of the major card networks (Visa, Mastercard, American
/// Express, Discover, JCB, Diners, RuPay). Digits only.
pub fn card_network(digits: &str) -> Option<&'static str> {
    let n = digits.len();
    let p = |k: usize| digits.get(..k).and_then(|s| s.parse::<u32>().ok()).unwrap_or(0);
    if digits.starts_with('4') && matches!(n, 13 | 16 | 19) {
        Some("visa")
    } else if n == 16 && ((51..=55).contains(&p(2)) || (2221..=2720).contains(&p(4))) {
        Some("mastercard")
    } else if n == 15 && matches!(p(2), 34 | 37) {
        Some("amex")
    } else if (16..=19).contains(&n) && (p(4) == 6011 || p(2) == 65 || (644..=649).contains(&p(3))) {
        Some("discover")
    } else if (16..=19).contains(&n) && (3528..=3589).contains(&p(4)) {
        Some("jcb")
    } else if n == 14 && (matches!(p(2), 36 | 38) || (300..=305).contains(&p(3))) {
        Some("diners")
    } else if n == 16 && (matches!(p(2), 60 | 81 | 82) || p(3) == 508) {
        Some("rupay")
    } else {
        None
    }
}

/// A payment card number: a known network prefix and length, and a valid Luhn digit.
pub fn card_valid(s: &str) -> bool {
    let digits: String = s.chars().filter(char::is_ascii_digit).collect();
    card_network(&digits).is_some() && luhn_valid(&digits)
}

/// IBAN lengths by country for the countries the detector accepts.
const IBAN_LENGTHS: &[(&str, usize)] = &[
    ("AD", 24),
    ("AE", 23),
    ("AT", 20),
    ("BE", 16),
    ("BG", 22),
    ("CH", 21),
    ("CY", 28),
    ("CZ", 24),
    ("DE", 22),
    ("DK", 18),
    ("EE", 20),
    ("ES", 24),
    ("FI", 18),
    ("FR", 27),
    ("GB", 22),
    ("GR", 27),
    ("HR", 21),
    ("HU", 28),
    ("IE", 22),
    ("IS", 26),
    ("IT", 27),
    ("LT", 20),
    ("LU", 20),
    ("LV", 21),
    ("MT", 31),
    ("NL", 18),
    ("NO", 15),
    ("PL", 28),
    ("PT", 25),
    ("RO", 24),
    ("SA", 24),
    ("SE", 24),
    ("SI", 19),
    ("SK", 24),
    ("TR", 26),
];

/// Expected IBAN length for a country code.
pub fn iban_length(country: &str) -> Option<usize> {
    IBAN_LENGTHS.iter().find(|(c, _)| *c == country).map(|(_, n)| *n)
}

/// ISO 13616: the country's length, then the number rearranged (first four characters
/// moved to the end, letters as 10..35) is 1 modulo 97. Spaces are ignored.
pub fn iban_valid(s: &str) -> bool {
    let compact: String = s.chars().filter(|c| !c.is_whitespace()).collect::<String>().to_ascii_uppercase();
    if compact.len() < 5 || !compact.chars().all(|c| c.is_ascii_alphanumeric()) {
        return false;
    }
    let (country, check) = (&compact[..2], &compact[2..4]);
    if !country.chars().all(|c| c.is_ascii_uppercase()) || !check.chars().all(|c| c.is_ascii_digit()) {
        return false;
    }
    if iban_length(country) != Some(compact.len()) {
        return false;
    }
    let rearranged = format!("{}{}", &compact[4..], &compact[..4]);
    let mut rem: u64 = 0;
    for c in rearranged.chars() {
        let v = match c {
            '0'..='9' => u64::from(c as u8 - b'0'),
            'A'..='Z' => u64::from(c as u8 - b'A') + 10,
            _ => return false,
        };
        rem = if v >= 10 { (rem * 100 + v) % 97 } else { (rem * 10 + v) % 97 };
    }
    rem == 1
}

/// Computes the two IBAN check digits for `country` and `bban` (used by the synthetic
/// data generator to build valid numbers).
pub fn iban_check_digits(country: &str, bban: &str) -> String {
    let probe = format!("{country}00{bban}");
    let rearranged = format!("{}{}", &probe[4..], &probe[..4]);
    let mut rem: u64 = 0;
    for c in rearranged.chars() {
        let v = match c {
            '0'..='9' => u64::from(c as u8 - b'0'),
            'A'..='Z' => u64::from(c as u8 - b'A') + 10,
            _ => 0,
        };
        rem = if v >= 10 { (rem * 100 + v) % 97 } else { (rem * 10 + v) % 97 };
    }
    format!("{:02}", 98 - rem)
}

const VERHOEFF_D: [[u8; 10]; 10] = [
    [0, 1, 2, 3, 4, 5, 6, 7, 8, 9],
    [1, 2, 3, 4, 0, 6, 7, 8, 9, 5],
    [2, 3, 4, 0, 1, 7, 8, 9, 5, 6],
    [3, 4, 0, 1, 2, 8, 9, 5, 6, 7],
    [4, 0, 1, 2, 3, 9, 5, 6, 7, 8],
    [5, 9, 8, 7, 6, 0, 4, 3, 2, 1],
    [6, 5, 9, 8, 7, 1, 0, 4, 3, 2],
    [7, 6, 5, 9, 8, 2, 1, 0, 4, 3],
    [8, 7, 6, 5, 9, 3, 2, 1, 0, 4],
    [9, 8, 7, 6, 5, 4, 3, 2, 1, 0],
];
const VERHOEFF_P: [[u8; 10]; 8] = [
    [0, 1, 2, 3, 4, 5, 6, 7, 8, 9],
    [1, 5, 7, 6, 2, 8, 3, 0, 9, 4],
    [5, 8, 0, 3, 7, 9, 6, 1, 4, 2],
    [8, 9, 1, 6, 0, 4, 3, 5, 2, 7],
    [9, 4, 5, 3, 1, 2, 8, 7, 6, 0],
    [4, 2, 8, 6, 5, 7, 3, 9, 0, 1],
    [2, 7, 9, 3, 8, 0, 6, 4, 1, 5],
    [7, 0, 4, 6, 9, 1, 3, 2, 5, 8],
];
const VERHOEFF_INV: [u8; 10] = [0, 4, 3, 2, 1, 5, 6, 7, 8, 9];

/// Verhoeff check over the digits of `s` (the last digit is the check digit).
pub fn verhoeff_valid(s: &str) -> bool {
    let digits: Vec<u8> = s.chars().filter_map(|c| c.to_digit(10)).map(|d| d as u8).collect();
    if digits.is_empty() {
        return false;
    }
    let mut c = 0u8;
    for (i, &d) in digits.iter().rev().enumerate() {
        c = VERHOEFF_D[c as usize][VERHOEFF_P[i % 8][d as usize] as usize];
    }
    c == 0
}

/// The Verhoeff check digit to append to `digits`.
pub fn verhoeff_digit(digits: &str) -> u8 {
    let mut c = 0u8;
    let ds: Vec<u8> = digits.chars().filter_map(|c| c.to_digit(10)).map(|d| d as u8).collect();
    for (i, &d) in ds.iter().rev().enumerate() {
        c = VERHOEFF_D[c as usize][VERHOEFF_P[(i + 1) % 8][d as usize] as usize];
    }
    VERHOEFF_INV[c as usize]
}

/// Aadhaar: 12 digits, the first 2 to 9 (0 and 1 are not issued), Verhoeff check digit.
pub fn aadhaar_valid(s: &str) -> bool {
    let digits: String = s.chars().filter(char::is_ascii_digit).collect();
    digits.len() == 12 && !digits.starts_with(['0', '1']) && verhoeff_valid(&digits)
}

/// US Social Security number in `AAA-GG-SSSS` form: area not 000, 666 or 900-999,
/// group not 00, serial not 0000.
pub fn ssn_valid(s: &str) -> bool {
    let digits: String = s.chars().filter(char::is_ascii_digit).collect();
    if digits.len() != 9 {
        return false;
    }
    let area: u32 = digits[..3].parse().unwrap_or(0);
    let group: u32 = digits[3..5].parse().unwrap_or(0);
    let serial: u32 = digits[5..].parse().unwrap_or(0);
    area != 0 && area != 666 && area < 900 && group != 0 && serial != 0
}

/// Indian PAN: five letters, four digits, a letter; the fourth letter is the holder
/// type (P person, C company, H HUF, F firm, A AOP, T trust, B BOI, L local authority,
/// J artificial juridical person, G government).
pub fn pan_valid(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() == 10
        && b[..5].iter().all(u8::is_ascii_uppercase)
        && b[5..9].iter().all(u8::is_ascii_digit)
        && b[9].is_ascii_uppercase()
        && b"PCHFATBLJG".contains(&b[3])
}

/// Shannon entropy in bits per character, used to tell secrets from words.
pub fn shannon_entropy(s: &str) -> f64 {
    if s.is_empty() {
        return 0.0;
    }
    let mut counts = [0u32; 256];
    for b in s.bytes() {
        counts[b as usize] += 1;
    }
    let n = s.len() as f64;
    counts.iter().filter(|&&c| c > 0).map(|&c| f64::from(c) / n).map(|p| -p * p.log2()).sum()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn luhn_accepts_test_cards_and_rejects_one_digit_changes() {
        // Network test numbers published for integration testing.
        for n in ["4111 1111 1111 1111", "5555-5555-5555-4444", "378282246310005", "6011111111111117"] {
            assert!(luhn_valid(n), "{n}");
            assert!(card_valid(n), "{n}");
        }
        assert!(!luhn_valid("4111 1111 1111 1112"));
        assert!(!card_valid("1234 5678 9012 3456"));
        // Luhn-valid but no network prefix: an order number, not a card.
        assert!(luhn_valid("0000000000000000") && !card_valid("0000000000000000"));
    }

    #[test]
    fn card_networks_are_recognised_by_prefix_and_length() {
        assert_eq!(card_network("4111111111111111"), Some("visa"));
        assert_eq!(card_network("2221000000000009"), Some("mastercard"));
        assert_eq!(card_network("371449635398431"), Some("amex"));
        assert_eq!(card_network("30569309025904"), Some("diners"));
        assert_eq!(card_network("3530111333300000"), Some("jcb"));
        assert_eq!(card_network("411111111111"), None);
    }

    #[test]
    fn iban_mod97_and_country_length() {
        assert!(iban_valid("GB82 WEST 1234 5698 7654 32"));
        assert!(iban_valid("DE89370400440532013000"));
        assert!(iban_valid("fr1420041010050500013m02606"));
        assert!(!iban_valid("GB82 WEST 1234 5698 7654 33"));
        assert!(!iban_valid("DE8937040044053201300")); // one character short
        assert!(!iban_valid("XX89370400440532013000")); // unknown country
        let bban = "370400440532013000";
        assert!(iban_valid(&format!("DE{}{bban}", iban_check_digits("DE", bban))));
    }

    #[test]
    fn verhoeff_detects_single_errors_and_transpositions() {
        assert!(verhoeff_valid("2363"));
        assert!(!verhoeff_valid("2364"));
        assert!(!verhoeff_valid("3263"));
        let body = "23412341234";
        let full = format!("{body}{}", verhoeff_digit(body));
        assert!(verhoeff_valid(&full));
        assert!(aadhaar_valid(&full));
        assert!(!aadhaar_valid(&format!("1{}", &full[1..])));
        for i in 0..11 {
            let mut b: Vec<u8> = full.bytes().collect();
            b.swap(i, i + 1);
            let swapped = String::from_utf8(b).unwrap();
            if swapped != full {
                assert!(!verhoeff_valid(&swapped), "transposition at {i} not caught");
            }
        }
    }

    #[test]
    fn ssn_issuance_rules() {
        assert!(ssn_valid("123-45-6789"));
        for bad in ["000-12-3456", "666-12-3456", "912-12-3456", "123-00-4567", "123-45-0000", "123-45-678"] {
            assert!(!ssn_valid(bad), "{bad}");
        }
    }

    #[test]
    fn pan_holder_type() {
        assert!(pan_valid("ABCPE1234F"));
        assert!(!pan_valid("ABCXE1234F"));
        assert!(!pan_valid("ABCPE12345"));
        assert!(!pan_valid("abcpe1234f"));
    }

    #[test]
    fn entropy_separates_words_from_random_strings() {
        assert!(shannon_entropy("aaaaaaaa") < 0.1);
        assert!(shannon_entropy("passwordpassword") < 3.0);
        assert!(shannon_entropy("q8Zr2LmX0vTb7KpW") > 3.5);
        assert_eq!(shannon_entropy(""), 0.0);
    }
}
