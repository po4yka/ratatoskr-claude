//! Splits a JSON document into the elements of its root array without holding the document.
//!
//! The export's largest file is one array of hundreds of megabytes, so it is never parsed whole.
//! The splitter only tracks strings and nesting, which has two uses: one element is held at a time,
//! and an element that is not valid JSON inside does not end the elements after it.

use std::io::{self, BufRead, BufReader, Read};

/// One element of the root array, or the root itself when it is not an array.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Record {
    /// The bytes of one element. They are balanced, not necessarily valid JSON.
    Bytes(Vec<u8>),
    /// An element larger than the limit. It was skipped and not held.
    TooLarge,
    /// The document ended inside an element, or holds something that is no element.
    Broken,
}

/// What stands at the root of the document.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Position {
    Start,
    InArray { after_element: bool },
    End,
}

/// The records of one document, in document order.
pub(super) struct Records<R> {
    reader: BufReader<R>,
    limit: usize,
    position: Position,
    array: bool,
}

impl<R: Read> Records<R> {
    pub(super) fn new(reader: R, limit: usize) -> Self {
        Self {
            reader: BufReader::with_capacity(256 * 1024, reader),
            limit,
            position: Position::Start,
            array: false,
        }
    }

    /// Whether the root is an array. Meaningful after the first [`Self::next`].
    pub(super) const fn is_array(&self) -> bool {
        self.array
    }

    /// Whether the document starts as an array. It reads no element.
    pub(super) fn is_root_array(&mut self) -> io::Result<bool> {
        Ok(self.peek()? == Some(b'['))
    }

    /// The next record, or `None` at the end of the document.
    pub(super) fn next(&mut self) -> io::Result<Option<Record>> {
        loop {
            let Some(byte) = self.peek()? else {
                let open = matches!(self.position, Position::InArray { .. });
                self.position = Position::End;
                return Ok(open.then_some(Record::Broken));
            };
            match (self.position, byte) {
                (Position::End, _) => {
                    self.drain()?;
                    return Ok(Some(Record::Broken));
                }
                (Position::Start, b'[') => {
                    self.reader.consume(1);
                    self.array = true;
                    self.position = Position::InArray {
                        after_element: false,
                    };
                }
                (Position::Start, _) => {
                    self.position = Position::End;
                    return self.element().map(Some);
                }
                (Position::InArray { .. }, b']') => {
                    self.reader.consume(1);
                    self.position = Position::End;
                }
                (
                    Position::InArray {
                        after_element: true,
                    },
                    b',',
                ) => {
                    self.reader.consume(1);
                    self.position = Position::InArray {
                        after_element: false,
                    };
                }
                (
                    Position::InArray {
                        after_element: false,
                    },
                    byte,
                ) if byte != b',' => {
                    self.position = Position::InArray {
                        after_element: true,
                    };
                    return self.element().map(Some);
                }
                (Position::InArray { .. }, _) => {
                    // Elements without a comma, or a comma without an element: there is no
                    // boundary left to trust.
                    self.position = Position::End;
                    self.drain()?;
                    return Ok(Some(Record::Broken));
                }
            }
        }
    }

    /// The next byte that is neither white space nor a byte order mark.
    fn peek(&mut self) -> io::Result<Option<u8>> {
        loop {
            let buffer = self.reader.fill_buf()?;
            if buffer.is_empty() {
                return Ok(None);
            }
            let skipped = buffer
                .iter()
                .take_while(|byte| {
                    byte.is_ascii_whitespace()
                        || (self.position == Position::Start && matches!(byte, 0xEF | 0xBB | 0xBF))
                })
                .count();
            let found = buffer.get(skipped).copied();
            self.reader.consume(skipped);
            if found.is_some() {
                return Ok(found);
            }
        }
    }

    fn drain(&mut self) -> io::Result<()> {
        io::copy(&mut self.reader, &mut io::sink()).map(|_| ())
    }

    fn element(&mut self) -> io::Result<Record> {
        let mut held = Vec::new();
        let mut too_large = false;
        let mut scan = Scan::default();
        loop {
            let buffer = self.reader.fill_buf()?;
            if buffer.is_empty() {
                // A scalar at the root ends with the document.
                return Ok(if !scan.is_complete_at_end() {
                    self.position = Position::End;
                    Record::Broken
                } else if too_large {
                    Record::TooLarge
                } else {
                    Record::Bytes(held)
                });
            }
            let (used, done) = scan.advance(buffer);
            if !too_large {
                if held.len().saturating_add(used) > self.limit {
                    too_large = true;
                    held = Vec::new();
                } else {
                    held.extend_from_slice(buffer.get(..used).unwrap_or_default());
                }
            }
            self.reader.consume(used);
            if done {
                if held.is_empty() && !too_large {
                    // A closing bracket stands where an element should start.
                    self.position = Position::End;
                    self.drain()?;
                    return Ok(Record::Broken);
                }
                return Ok(if too_large {
                    Record::TooLarge
                } else {
                    Record::Bytes(held)
                });
            }
        }
    }
}

/// Where a scan stands inside one element.
#[derive(Debug, Default)]
struct Scan {
    depth: usize,
    in_string: bool,
    escaped: bool,
    scalar: bool,
}

impl Scan {
    /// Reads one byte inside a string and answers whether the string ended.
    const fn ends_string(&mut self, byte: u8) -> bool {
        if self.escaped {
            self.escaped = false;
        } else if byte == b'\\' {
            self.escaped = true;
        } else if byte == b'"' {
            self.in_string = false;
        }
        !self.in_string
    }

    /// How many bytes of `buffer` belong to the element, and whether the element ended there.
    fn advance(&mut self, buffer: &[u8]) -> (usize, bool) {
        for (index, byte) in buffer.iter().enumerate() {
            if self.in_string {
                if self.ends_string(*byte) && self.depth == 0 {
                    return (index + 1, true);
                }
                continue;
            }
            match byte {
                b'"' if !self.scalar => self.in_string = true,
                b'{' | b'[' if !self.scalar => self.depth += 1,
                b'}' | b']' if self.depth > 0 => {
                    self.depth -= 1;
                    if self.depth == 0 {
                        return (index + 1, true);
                    }
                }
                b',' | b']' | b'}' if self.depth == 0 => return (index, true),
                _ if self.depth == 0 => {
                    if byte.is_ascii_whitespace() {
                        return (index, true);
                    }
                    self.scalar = true;
                }
                _ => {}
            }
        }
        (buffer.len(), false)
    }

    const fn is_complete_at_end(&self) -> bool {
        self.scalar && self.depth == 0 && !self.in_string
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn all(document: &str, limit: usize) -> Vec<String> {
        // A reader that gives one byte at a time puts every boundary on a refill.
        struct Slow<'a>(&'a [u8]);
        impl Read for Slow<'_> {
            fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
                let (Some((first, rest)), Some(slot)) = (self.0.split_first(), out.first_mut())
                else {
                    return Ok(0);
                };
                *slot = *first;
                self.0 = rest;
                Ok(1)
            }
        }
        let mut records = Records::new(Slow(document.as_bytes()), limit);
        let mut found = Vec::new();
        while let Some(record) = records.next().expect("memory never fails") {
            found.push(match record {
                Record::Bytes(bytes) => String::from_utf8(bytes).expect("the input is text"),
                Record::TooLarge => "<large>".to_owned(),
                Record::Broken => "<broken>".to_owned(),
            });
            assert!(found.len() < 20, "the splitter always moves on");
        }
        found
    }

    #[test]
    fn the_elements_of_a_root_array_come_one_by_one() {
        assert_eq!(
            all("\u{feff} [ {\"a\":[1,{}]} , \"x]\\\"\" ,12, true ] \n", 100),
            ["{\"a\":[1,{}]}", "\"x]\\\"\"", "12", "true"]
        );
        assert_eq!(all("[]", 100), [] as [String; 0]);
        assert_eq!(all("{\"a\":1}", 100), ["{\"a\":1}"]);
    }

    #[test]
    fn an_element_over_the_limit_is_skipped_and_the_next_one_is_read() {
        assert_eq!(all("[{\"a\":\"long\"},{}]", 5), ["<large>", "{}"]);
    }

    #[test]
    fn a_document_that_ends_early_or_loses_its_separators_is_broken() {
        assert_eq!(all("[{},{\"a\":", 100), ["{}", "<broken>"]);
        assert_eq!(all("[{}", 100), ["{}", "<broken>"]);
        assert_eq!(all("[{} {}]", 100), ["{}", "<broken>"]);
        assert_eq!(all("[{}] x", 100), ["{}", "<broken>"]);
        assert_eq!(all("[}]", 100), ["<broken>"]);
    }
}
