//! S3 XML responses, read into a small element tree.

use quick_xml::events::Event;
use quick_xml::Reader;

/// Deepest nesting accepted; S3 responses use at most five levels.
const MAX_DEPTH: usize = 16;

/// An element by local name; namespaces and attributes are ignored.
#[derive(Debug, Default)]
pub(super) struct Element {
    pub name: String,
    pub text: String,
    pub children: Vec<Element>,
}

impl Element {
    /// Text of the first child named `name`.
    pub(super) fn text_of(&self, name: &str) -> Option<&str> {
        self.children
            .iter()
            .find(|e| e.name == name)
            .map(|e| e.text.as_str())
    }

    pub(super) fn children_named<'a>(
        &'a self,
        name: &'static str,
    ) -> impl Iterator<Item = &'a Element> + 'a {
        self.children.iter().filter(move |e| e.name == name)
    }
}

/// Parse a document and return its root element.  Only the predefined
/// entities and character references are resolved; a DOCTYPE is refused, and
/// so is text outside the root.
/// `None` for anything malformed, truncated or too deep.
pub(super) fn parse(body: &[u8]) -> Option<Element> {
    let mut reader = Reader::from_str(std::str::from_utf8(body).ok()?);
    let mut stack: Vec<Element> = Vec::new();
    let mut root: Option<Element> = None;
    let open = |name: &[u8]| -> Option<Element> {
        Some(Element {
            name: std::str::from_utf8(name).ok()?.to_string(),
            ..Element::default()
        })
    };
    loop {
        let closed = match reader.read_event().ok()? {
            Event::Start(start) => {
                if stack.len() == MAX_DEPTH || root.is_some() {
                    return None;
                }
                stack.push(open(start.local_name().as_ref())?);
                continue;
            }
            Event::Empty(start) => open(start.local_name().as_ref())?,
            Event::End(_) => stack.pop()?,
            Event::Text(text) => {
                let text = text.unescape().ok()?;
                match stack.last_mut() {
                    Some(element) => element.text.push_str(&text),
                    None if text
                        .trim_matches(['\u{feff}', ' ', '\t', '\r', '\n'])
                        .is_empty() => {}
                    None => return None,
                }
                continue;
            }
            Event::CData(text) => {
                stack.last_mut()?.text.push_str(&text.decode().ok()?);
                continue;
            }
            Event::DocType(_) => return None,
            Event::Eof => return if stack.is_empty() { root } else { None },
            _ => continue,
        };
        match stack.last_mut() {
            Some(parent) => parent.children.push(closed),
            None if root.is_none() => root = Some(closed),
            None => return None,
        }
    }
}

/// `<Error><Code>` of an error response.
pub(super) fn error_code(body: &[u8]) -> Option<String> {
    let root = parse(body)?;
    if root.name != "Error" {
        return None;
    }
    root.text_of("Code").map(|code| code.trim().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_namespaces_entities_and_empty_elements() {
        let root = parse(
            br#"<?xml version="1.0" encoding="UTF-8"?>
<x:R xmlns:x="urn:x"><x:Key>a &amp; b&#x20;&lt;c&gt; </x:Key><Empty/><Key><![CDATA[<d>]]></Key></x:R>"#,
        )
        .unwrap();
        assert_eq!(root.name, "R");
        let keys: Vec<_> = root
            .children_named("Key")
            .map(|e| e.text.as_str())
            .collect();
        assert_eq!(keys, ["a & b <c> ", "<d>"]);
        assert_eq!(root.text_of("Empty"), Some(""));
        assert_eq!(root.text_of("Nope"), None);
    }

    #[test]
    fn refuses_doctype_unknown_entities_truncation_and_depth() {
        let deep = format!("{}{}", "<a>".repeat(17), "</a>".repeat(17));
        for bad in [
            "<!DOCTYPE r [<!ENTITY e \"x\">]><r>&e;</r>",
            "<r>&e;</r>",
            "<r><a>",
            "<r></s>",
            "",
            "plain",
            "<r/><r/>",
            "junk<r/>",
            "<r/>junk",
            &deep,
        ] {
            assert!(parse(bad.as_bytes()).is_none(), "{bad}");
        }
    }

    #[test]
    fn error_code_needs_an_error_root() {
        let body = b"<Error><Code>NoSuchKey</Code><Message>secret prose</Message></Error>";
        assert_eq!(error_code(body).as_deref(), Some("NoSuchKey"));
        assert_eq!(error_code(b"<R><Code>NoSuchKey</Code></R>"), None);
        assert_eq!(error_code(b"404 page not found"), None);
    }
}
