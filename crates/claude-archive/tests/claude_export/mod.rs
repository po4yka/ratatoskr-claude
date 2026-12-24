//! Archives in the publicly described shape of the Claude consumer export, written by hand from
//! that description. Every id, name and text is invented.
#![expect(
    clippy::expect_used,
    reason = "integration-test scaffolding: a failed setup step must fail the test loudly"
)]

use std::io::Write as _;

use serde_json::{Value, json};

/// A ZIP with these entries, in this order.
pub(crate) fn archive(entries: &[(&str, &[u8])]) -> Vec<u8> {
    let mut writer = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    for (name, bytes) in entries {
        writer
            .start_file(*name, zip::write::SimpleFileOptions::default())
            .expect("the entry starts");
        writer.write_all(bytes).expect("the entry writes");
    }
    writer.finish().expect("the archive closes").into_inner()
}

pub(crate) fn bytes(value: &Value) -> Vec<u8> {
    serde_json::to_vec(value).expect("the fixture serializes")
}

/// An archive that holds only `conversations.json`.
pub(crate) fn conversations(records: &Value) -> Vec<u8> {
    archive(&[("conversations.json", &bytes(records))])
}

pub(crate) fn conversation(uuid: &str, messages: &Value) -> Value {
    json!({
        "uuid": uuid,
        "name": format!("Garden {uuid}"),
        "summary": "",
        "created_at": "2026-11-01T08:00:00.120000Z",
        "updated_at": "2026-11-01T09:00:00Z",
        "account": {"uuid": "account-1"},
        "chat_messages": messages,
    })
}

pub(crate) fn message(uuid: &str, parent: Option<&str>, sender: &str, content: &Value) -> Value {
    let mut message = json!({
        "uuid": uuid,
        "sender": sender,
        "text": "",
        "content": content,
        "created_at": "2026-11-01T08:00:01Z",
        "updated_at": "2026-11-01T08:00:01Z",
        "attachments": [],
        "files": [],
    });
    if let (Some(parent), Some(object)) = (parent, message.as_object_mut()) {
        object.insert("parent_message_uuid".to_owned(), json!(parent));
    }
    message
}

pub(crate) fn text(value: &str) -> Value {
    json!({"type": "text", "text": value, "citations": []})
}

/// A call of the Artifact tool.
pub(crate) fn artifact(input: &Value) -> Value {
    json!({"type": "tool_use", "name": "artifacts", "input": input})
}
