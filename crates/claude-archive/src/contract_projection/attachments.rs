//! The text of attachments in a conversation fact.
//!
//! An attachment is a document that the owner pasted or uploaded, not the owner's words, so the
//! first line of its part names it. A conversation is never lost to an attachment: what a part or
//! the fact cannot hold is left out and named by a `withheld_part`.

use super::*;

/// The most characters of a file name that the first line of an attachment repeats.
pub(super) const NAME_CHARACTERS: i32 = 255;

/// What an envelope adds to its conversation at most. The fit is decided from the conversation
/// alone, so the same conversation always gives the same fact, whatever import it comes from.
const ENVELOPE_BYTES: usize = 4096;

/// The text of one attachment as the database gave it.
pub(super) struct AttachmentText {
    /// The size of the whole text.
    pub(super) bytes: usize,
    pub(super) name: Option<String>,
    /// The start of the text, or `None` when no fact has room for it.
    pub(super) text: Option<String>,
}

/// An attachment with text, and the place of the withheld part that stands for it.
pub(super) struct Attachment {
    pub(super) message: usize,
    pub(super) part: usize,
    pub(super) text: AttachmentText,
}

/// Puts the text of the attachments into `conversation`, and returns whether any text was left out.
///
/// The largest attachments are left out first until the fact fits, of two equal ones the later.
/// The content digest of the conversation is out of date afterwards.
pub(super) fn insert(
    conversation: &mut AiConversation,
    attachments: Vec<Attachment>,
    max_event_bytes: usize,
) -> Result<bool, ReparseError> {
    if attachments.is_empty() {
        return Ok(false);
    }
    let mut size = serde_json::to_vec(&*conversation)?.len();
    let limit = max_event_bytes.saturating_sub(ENVELOPE_BYTES);
    let mut withheld = false;
    let mut texts = Vec::new();
    let mut smallest_first = attachments;
    smallest_first.sort_by_key(|entry| (entry.text.bytes, entry.message, entry.part));
    for Attachment {
        message,
        part,
        text,
    } in smallest_first
    {
        let placeholder = conversation
            .messages
            .get(message)
            .and_then(|message| message.parts.get(part));
        let Some((parts, whole)) = text_parts(text) else {
            withheld = true;
            continue;
        };
        // The withheld part goes away. A comma stands between two parts.
        let removed = serde_json::to_vec(&placeholder)?.len() + 1;
        let mut added = 0;
        for part in &parts {
            added += serde_json::to_vec(part)?.len() + 1;
        }
        let grown = (size + added).saturating_sub(removed);
        if grown > limit {
            // Every one after it is at least as large.
            withheld = true;
            break;
        }
        size = grown;
        withheld |= !whole;
        texts.push((message, part, parts));
    }
    // From the back, so that the places before stay true.
    texts.sort_by_key(|(message, part, _)| std::cmp::Reverse((*message, *part)));
    for (message, part, parts) in texts {
        if let Some(message) = conversation.messages.get_mut(message)
            && part < message.parts.len()
        {
            message.parts.splice(part..=part, parts);
        }
    }
    Ok(withheld)
}

/// The parts of one attachment and whether they hold all of it, or `None` when its text was not
/// read.
///
/// A text part holds at most [`AiText::MAX_LEN`] bytes. A longer attachment is cut at a character,
/// and a withheld part names the size of the rest.
fn text_parts(attachment: AttachmentText) -> Option<(Vec<AiContentPart>, bool)> {
    let text = attachment.text?;
    let mut held = match attachment.name.as_deref().map(str::trim) {
        Some(name) if !name.is_empty() => {
            format!("Attachment: {}\n", name.replace(char::is_control, " "))
        }
        _ => "Attachment without a name\n".to_owned(),
    };
    let end = text.floor_char_boundary(AiText::MAX_LEN.saturating_sub(held.len()));
    let start = text.get(..end)?;
    // The contract takes no control character except line breaks and tabs. A page break of a PDF
    // is one.
    held.extend(start.chars().map(|character| match character {
        '\n' | '\r' | '\t' => character,
        other if other.is_ascii_control() => ' ',
        other => other,
    }));
    let mut parts = vec![AiContentPart::Text {
        text: AiText::parse(&held).ok()?,
    }];
    let rest = attachment.bytes.saturating_sub(start.len());
    if rest > 0 {
        parts.push(AiContentPart::Unknown(serde_json::json!({
            "part_kind": "withheld_part",
            "source_kind": "attachment",
            "byte_size": rest,
        })));
    }
    Some((parts, rest == 0))
}
