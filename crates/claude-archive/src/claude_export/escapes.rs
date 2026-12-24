//! Repairs the two JSON escapes that PostgreSQL cannot store.
//!
//! `\u0000` is valid JSON and no text or `jsonb` value may hold it. A lone surrogate, which a cut
//! through a character pair leaves behind, is no character at all. Both become U+FFFD, in place and
//! before parsing, and each one is counted.

/// Replaces every such escape in `json` and returns how many there were.
pub(super) fn repair(json: &mut [u8]) -> u64 {
    let mut replaced = 0;
    let mut at = 0;
    while let Some(found) = json
        .get(at..)
        .and_then(|rest| rest.iter().position(|byte| *byte == b'\\'))
    {
        let start = at + found;
        let Some(unit) = unit_at(json, start) else {
            // Any other escape is two bytes, and the second may itself be a backslash.
            at = start + 2;
            continue;
        };
        let paired = (0xD800..0xDC00).contains(&unit)
            && unit_at(json, start + 6).is_some_and(|low| (0xDC00..0xE000).contains(&low));
        if paired {
            at = start + 12;
            continue;
        }
        if (unit == 0 || (0xD800..0xE000).contains(&unit))
            && let Some(digits) = json.get_mut(start + 2..start + 6)
        {
            digits.copy_from_slice(b"fffd");
            replaced += 1;
        }
        at = start + 6;
    }
    replaced
}

/// The code unit of the `\uXXXX` escape at `start`.
fn unit_at(json: &[u8], start: usize) -> Option<u16> {
    let escape = json.get(start..start + 6)?;
    let digits = escape.strip_prefix(b"\\u")?;
    if !digits.iter().all(u8::is_ascii_hexdigit) {
        return None;
    }
    u16::from_str_radix(std::str::from_utf8(digits).ok()?, 16).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_nul_and_a_lone_surrogate_are_replaced() {
        let mut json =
            br#"["a\u0000b","\ud83d\ude00","\ud83d","\ude00x","\\u0000","\u00e9\n","\ud83d\u0041"]"#
                .to_vec();
        assert_eq!(repair(&mut json), 4);
        let texts: Vec<String> = serde_json::from_slice(&json).expect("the result is valid JSON");
        assert_eq!(
            texts,
            [
                "a\u{fffd}b",
                "\u{1f600}",
                "\u{fffd}",
                "\u{fffd}x",
                "\\u0000",
                "\u{e9}\n",
                "\u{fffd}A"
            ]
        );
    }

    #[test]
    fn a_cut_escape_at_the_end_is_left_alone() {
        for text in ["\"\\", "\"\\u00", "\"\\ud83d\\u"] {
            let mut json = text.as_bytes().to_vec();
            let _replaced = repair(&mut json);
            assert_eq!(json.len(), text.len());
        }
    }
}
