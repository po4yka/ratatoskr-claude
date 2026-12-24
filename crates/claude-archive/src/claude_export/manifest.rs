//! The parts a `manifest.json` lists.
//!
//! No public source describes the shape of the manifest, only that it leads to the files of the
//! export. The list is therefore found by looking for ZIP names in any position. A link carries a
//! signature that opens the user's data, so only the file name of a link is taken.

use serde_json::Value;

/// The most parts a report names.
const MAX_PARTS: usize = 200;
/// The longest part name a report keeps, in characters.
const MAX_NAME: usize = 200;

/// One part the manifest lists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ListedPart {
    pub(crate) name: String,
    /// The SHA-256 beside the name, when the manifest gives one.
    pub(crate) sha256: Option<String>,
}

/// Every distinct ZIP the manifest names, in document order.
pub(super) fn listed_parts(manifest: &Value) -> Vec<ListedPart> {
    let mut parts: Vec<ListedPart> = Vec::new();
    collect(manifest, None, &mut parts);
    parts
}

fn collect(value: &Value, sha256: Option<&str>, parts: &mut Vec<ListedPart>) {
    match value {
        Value::String(text) => {
            if let Some(name) = zip_name(text)
                && parts.len() < MAX_PARTS
                && !parts.iter().any(|part| part.name == name)
            {
                parts.push(ListedPart {
                    name,
                    sha256: sha256.map(str::to_ascii_lowercase),
                });
            }
        }
        Value::Array(items) => items.iter().for_each(|item| collect(item, None, parts)),
        Value::Object(members) => {
            let digest = members
                .values()
                .filter_map(Value::as_str)
                .find(|text| text.len() == 64 && text.bytes().all(|byte| byte.is_ascii_hexdigit()));
            for (key, member) in members {
                if let Some(name) = zip_name(key) {
                    collect(
                        &Value::String(name),
                        member.as_str().filter(|text| text.len() == 64),
                        parts,
                    );
                }
                collect(member, digest, parts);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

/// The last path segment of a path or link without its query, when it names a ZIP.
fn zip_name(text: &str) -> Option<String> {
    let path = text.split(['?', '#']).next()?;
    let name = path.rsplit('/').next()?;
    let is_zip = std::path::Path::new(name)
        .extension()
        .is_some_and(|extension| extension.eq_ignore_ascii_case("zip"));
    (is_zip && !name.contains(char::is_control)).then(|| name.chars().take(MAX_NAME).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_part_is_named_without_its_link_and_keeps_its_digest() {
        let digest = "A".repeat(64);
        let manifest = serde_json::json!({
            "parts": [
                {"name": "part-1.zip", "sha256": digest},
                {"url": "https://example.com/d/part-2.zip?sig=secret#x"},
                "https://example.com/d/part-2.zip",
                "readme.txt"
            ],
            "count": 2
        });
        assert_eq!(
            listed_parts(&manifest),
            [
                ListedPart {
                    name: "part-1.zip".to_owned(),
                    sha256: Some("a".repeat(64)),
                },
                ListedPart {
                    name: "part-2.zip".to_owned(),
                    sha256: None,
                }
            ]
        );
    }
}
