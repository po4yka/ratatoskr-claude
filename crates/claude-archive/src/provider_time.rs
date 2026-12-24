//! Times as a provider writes them.
//!
//! A wire timestamp has one canonical spelling, and a provider does not follow it: a fraction may
//! end in zero and an offset may stand in for `Z`. Every RFC 3339 form is read here. A value that
//! is no time stays absent and is counted by the completeness report, never dropped in silence.

use ratatoskr_identifiers::WireTimestamp;

/// The instant `raw` names, or `None` when it is not a time.
pub(crate) fn provider_instant(raw: &str) -> Option<WireTimestamp> {
    raw.parse::<jiff::Timestamp>()
        .ok()
        .map(WireTimestamp::from_jiff)
}

/// The canonical spelling of an optional provider time.
pub(crate) fn provider_instant_text(raw: Option<&str>) -> Option<String> {
    raw.and_then(provider_instant)
        .map(|instant| instant.to_string())
}

/// Whether a time was supplied that cannot be read.
pub(crate) fn is_unreadable(raw: Option<&str>) -> bool {
    raw.is_some_and(|value| provider_instant(value).is_none())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_rfc_3339_spelling_of_an_instant_is_the_same_instant() {
        for raw in [
            "2026-11-01T08:00:00.5Z",
            "2026-11-01T08:00:00.500000Z",
            "2026-11-01T08:00:00.50+00:00",
            "2026-11-01T10:00:00.5+02:00",
            "2026-11-01t08:00:00.5z",
        ] {
            assert_eq!(
                provider_instant_text(Some(raw)).as_deref(),
                Some("2026-11-01T08:00:00.5Z"),
                "{raw}"
            );
        }
    }

    #[test]
    fn a_value_that_is_no_instant_is_unreadable() {
        for raw in [
            "",
            "yesterday",
            "2026-11-01T08:00:00",
            "2026-13-01T08:00:00Z",
        ] {
            assert!(is_unreadable(Some(raw)), "{raw}");
        }
        assert!(!is_unreadable(None));
    }
}
