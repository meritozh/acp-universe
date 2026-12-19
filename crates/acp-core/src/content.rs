use crate::schema::{ContentBlock, EmbeddedResourceResource};

/// Flatten ACP `ContentBlock` items into a plain-text prompt string while
/// preserving resource URIs and embedded resource contents.
#[must_use]
pub fn flatten_content_blocks(blocks: &[ContentBlock]) -> String {
    let mut parts = Vec::with_capacity(blocks.len());
    for block in blocks {
        match block {
            ContentBlock::Text(text) => {
                if !text.text.is_empty() {
                    parts.push(text.text.clone());
                }
            }
            ContentBlock::ResourceLink(link) => {
                parts.push(format!("[Resource: {} ({})]", link.name, link.uri));
            }
            ContentBlock::Resource(embedded) => match &embedded.resource {
                EmbeddedResourceResource::TextResourceContents(text_res) => {
                    parts.push(format!(
                        "[File: {}]\n{}",
                        text_res.uri, text_res.text
                    ));
                }
                EmbeddedResourceResource::BlobResourceContents(blob_res) => {
                    parts.push(format!(
                        "[Binary Resource: {} ({} bytes base64)]",
                        blob_res.uri,
                        blob_res.blob.len()
                    ));
                }
                _ => {}
            },
            ContentBlock::Image(img) => {
                parts.push(format!("[Image: {}]", img.mime_type));
            }
            ContentBlock::Audio(audio) => {
                parts.push(format!("[Audio: {}]", audio.mime_type));
            }
            _ => {}
        }
    }
    parts.join("\n\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::TextContent;

    #[test]
    fn flattens_text_blocks() {
        let blocks = vec![
            ContentBlock::Text(TextContent::new("Hello")),
            ContentBlock::Text(TextContent::new("World")),
        ];
        assert_eq!(flatten_content_blocks(&blocks), "Hello\n\nWorld");
    }
}
