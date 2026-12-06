//! Tests and parsers of the numbers in raw fields, shared by the format decoders.

use std::ops::Range;

/// Whether `str::parse::<u64>` accepts `line[field]`: the test of a start or end field.
/// A value past `u32::MAX` is a coordinate too; the scan fails if such a record is
/// emitted.
///
/// Every record passes through here, so the usual case (up to sixteen digits, with
/// sixteen bytes of line to load) is tested on one 128-bit word, without a branch that
/// depends on the number of digits.
#[inline(always)]
pub fn is_coordinate(line: &[u8], field: &Range<usize>) -> bool {
    const ZEROS: u128 = u128::from_le_bytes([b'0'; 16]);
    const HIGH: u128 = u128::from_le_bytes([0xf0; 16]);
    const SIX: u128 = u128::from_le_bytes([6; 16]);
    let len = field.end - field.start;
    if let Some(bytes) = line.get(field.start..field.start + 16)
        && (1..=16).contains(&len)
    {
        let word = u128::from_le_bytes(bytes.try_into().expect("sixteen bytes"));
        // Keep the field's bytes and read every byte after it as the digit zero.
        let mask = u128::MAX >> (8 * (16 - len));
        let word = (word & mask) | (ZEROS & !mask);
        // A digit is a byte from 0x30 to 0x39. The first test leaves the bytes whose
        // high half is 3 (0x30 to 0x3f). Adding six to such a byte gives at most 0x45,
        // so no byte carries into the next one, and the high half stays 3 only for
        // 0x30 to 0x39.
        if word & HIGH == ZEROS && word.wrapping_add(SIX) & HIGH == ZEROS {
            return true;
        }
    }
    parses_as_u64(&line[field.start..field.end])
}

/// `str::parse::<u64>` on bytes, for the fields the fast test does not settle.
#[inline(never)]
fn parses_as_u64(bytes: &[u8]) -> bool {
    std::str::from_utf8(bytes).is_ok_and(|text| text.parse::<u64>().is_ok())
}

/// `str::parse::<u32>` on bytes, with a fast path for plain digits.
#[inline]
pub fn parse_u32(bytes: &[u8]) -> Option<u32> {
    // Nine digits always fit a `u32`.
    if bytes.is_empty() || bytes.len() > 9 {
        return std::str::from_utf8(bytes).ok()?.parse().ok();
    }
    let mut value = 0u32;
    for &byte in bytes {
        let digit = byte.wrapping_sub(b'0');
        if digit > 9 {
            return std::str::from_utf8(bytes).ok()?.parse().ok();
        }
        value = value * 10 + u32::from(digit);
    }
    Some(value)
}

/// The value of a coordinate field, less `shift`, when a `UInt32` column cannot hold it.
#[inline]
pub fn coordinate_beyond_u32(bytes: &[u8], shift: u64) -> Option<u64> {
    std::str::from_utf8(bytes)
        .ok()
        .and_then(|text| text.parse::<u64>().ok())
        .map(|value| value.saturating_sub(shift))
        .filter(|value| *value > u64::from(u32::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_u32_like_str_parse() {
        for text in [
            "0",
            "1",
            "007",
            "+5",
            "4294967295",
            "4294967296",
            "",
            "-1",
            "1 ",
            "12a",
            "999999999",
            "1000000000",
        ] {
            assert_eq!(
                parse_u32(text.as_bytes()),
                text.parse::<u32>().ok(),
                "{text}"
            );
        }
        assert_eq!(parse_u32(b"\xff"), None);
    }

    #[test]
    fn a_coordinate_is_what_parses_as_u64() {
        let tail = "\t.\t+\t.\tID=a;Name=b;note=long enough";
        for (text, expected) in [
            ("0", true),
            ("7", true),
            ("007", true),
            ("123456789", true),
            ("1234567890123456", true),
            ("12345678901234567", true),
            ("18446744073709551615", true),
            ("18446744073709551616", false),
            ("+5", true),
            ("", false),
            ("-5", false),
            ("12a4", false),
            ("1:", false),
            ("1/", false),
            ("1 ", false),
            ("?5", false),
            ("\u{0661}", false),
        ] {
            assert_eq!(
                text.parse::<u64>().is_ok(),
                expected,
                "reference for {text:?}"
            );
            // Once with a long line behind the field, once with the field at its end.
            for line in [format!("{text}{tail}"), text.to_string()] {
                assert_eq!(
                    is_coordinate(line.as_bytes(), &(0..text.len())),
                    expected,
                    "{line:?}"
                );
            }
        }
        assert!(!is_coordinate(b"\xff", &(0..1)));
        // Every byte value in every position of a sixteen-byte field.
        for position in 0..16 {
            for byte in 0..=255u8 {
                let mut field = *b"1234567890123456";
                field[position] = byte;
                let expected =
                    std::str::from_utf8(&field).is_ok_and(|text| text.parse::<u64>().is_ok());
                assert_eq!(is_coordinate(&field, &(0..16)), expected, "{field:?}");
            }
        }
    }

    #[test]
    fn a_coordinate_beyond_u32_is_reported_after_the_shift() {
        assert_eq!(coordinate_beyond_u32(b"4294967295", 0), None);
        assert_eq!(coordinate_beyond_u32(b"4294967296", 0), Some(4_294_967_296));
        // A zero-based start is one less than the field.
        assert_eq!(coordinate_beyond_u32(b"4294967296", 1), None);
        assert_eq!(coordinate_beyond_u32(b"4294967297", 1), Some(4_294_967_296));
        assert_eq!(coordinate_beyond_u32(b"0", 1), None);
        assert_eq!(coordinate_beyond_u32(b"x", 0), None);
    }
}
