//! Turns recorded text into safe HTML.

use std::collections::HashSet;

use anyhow::{Context, Result, bail, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use maud::{Markup, PreEscaped, html};
use pulldown_cmark::{Options, Parser};
use serde_json::Value;

use crate::turn::shorten_attachments;

const MAX_IMAGE: usize = 24 * 1024 * 1024;

/// A message stored as a JSON array of parts with an image or another attachment.
pub struct MixedContent {
    text: String,
    images: Vec<ImagePart>,
}

impl MixedContent {
    /// Keep the images and the start of the text. Returns whether text was cut.
    pub fn shorten(&mut self, max_bytes: usize) -> bool {
        if self.text.len() <= max_bytes {
            return false;
        }
        let mut end = max_bytes;
        while !self.text.is_char_boundary(end) {
            end -= 1;
        }
        self.text.truncate(end);
        true
    }
}

struct ImagePart {
    index: usize,
    /// The media type of embedded data, or `None` for a link.
    mime: Option<String>,
    url: String,
}

/// Whether a step of this kind can carry image parts. In other kinds, JSON
/// that looks like an image part is text.
pub fn can_hold_images(kind: &str) -> bool {
    matches!(kind, "UserMessage" | "SystemMessage" | "ToolResult")
}

/// Whether a text can be a JSON array of message parts.
pub fn starts_with_parts(text: &str) -> bool {
    text.strip_prefix('[')
        .is_some_and(|rest| rest.trim_start().starts_with('{'))
}

pub fn parse_mixed_content(text: &str) -> Option<MixedContent> {
    let Value::Array(parts) = serde_json::from_str(text).ok()? else {
        return None;
    };
    let mut texts = Vec::new();
    let mut images = Vec::new();
    let mut attachments = false;
    for (index, part) in parts.iter().enumerate() {
        let url = match part["type"].as_str()? {
            "text" => {
                texts.push(part["text"].as_str()?.to_owned());
                continue;
            }
            "image" => {
                let source = &part["source"];
                match source["data"].as_str() {
                    Some(data) => {
                        format!("data:{};base64,{data}", source["media_type"].as_str()?)
                    }
                    None => source["url"].as_str()?.to_owned(),
                }
            }
            "image_url" => {
                let image = &part["image_url"];
                image["url"].as_str().or(image.as_str())?.to_owned()
            }
            other => {
                texts.push(format!("[{other}]"));
                attachments = true;
                continue;
            }
        };
        let mime = url
            .strip_prefix("data:")
            .and_then(|rest| rest.split(";base64,").next())
            .map(str::to_owned);
        images.push(ImagePart { index, mime, url });
    }
    let text = match (images.is_empty(), attachments) {
        (false, _) => texts.join("\n\n"),
        // Without an image, only known attachments tell a message from other JSON.
        (true, true) => shorten_attachments(text)?,
        (true, false) => return None,
    };
    Some(MixedContent { text, images })
}

/// The media type and bytes of an embedded image.
pub fn image(text: &str, index: usize) -> Result<(&'static str, Vec<u8>)> {
    let mixed = parse_mixed_content(text).context("image not found")?;
    let image = mixed
        .images
        .iter()
        .find(|image| image.index == index)
        .context("image not found")?;
    decode_data_url(&image.url)
}

fn decode_data_url(url: &str) -> Result<(&'static str, Vec<u8>)> {
    let (mime, data) = url
        .strip_prefix("data:")
        .and_then(|rest| rest.split_once(";base64,"))
        .context("the image is not embedded")?;
    let mime = image_type(mime).with_context(|| format!("unsupported image media type: {mime}"))?;
    let data: String = data.chars().filter(|c| !c.is_whitespace()).collect();
    let bytes = STANDARD.decode(data)?;
    ensure!(
        bytes.len() <= MAX_IMAGE,
        "the image is too large to display"
    );
    let valid = match mime {
        "image/png" => bytes.starts_with(b"\x89PNG\r\n\x1a\n"),
        "image/jpeg" => bytes.starts_with(&[0xff, 0xd8, 0xff]),
        "image/gif" => bytes.starts_with(b"GIF8"),
        "image/webp" => bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP"),
        _ => bytes.starts_with(b"BM"),
    };
    if !valid {
        bail!("the image bytes do not match {mime}");
    }
    Ok((mime, bytes))
}

fn image_type(mime: &str) -> Option<&'static str> {
    Some(match mime {
        "image/png" => "image/png",
        "image/jpeg" | "image/jpg" => "image/jpeg",
        "image/gif" => "image/gif",
        "image/webp" => "image/webp",
        "image/bmp" => "image/bmp",
        _ => return None,
    })
}

pub fn render_mixed(mixed: &MixedContent, step_id: &str) -> Markup {
    html! {
        (render_markdown(&mixed.text))
        @for image in &mixed.images {
            @match image.mime.as_deref() {
                Some(mime) if image_type(mime).is_some() => {
                    img class="embedded-image" src={ "/steps/" (step_id) "/images/" (image.index) }
                        alt={ "Captured image " (image.index) } loading="lazy";
                }
                Some(mime) => p class="notice" { "Unsupported captured image media type: " (mime) },
                None => p class="notice" {
                    "External image omitted"
                    @if image.url.starts_with("https://") || image.url.starts_with("http://") {
                        ": "
                        a href=(image.url) target="_blank" rel="nofollow noopener noreferrer" { "open source URL" }
                    }
                },
            }
        }
    }
}

/// Render recorded Markdown without scripts, forms, images or other active content.
pub fn render_markdown(text: &str) -> Markup {
    let options =
        Options::ENABLE_TABLES | Options::ENABLE_FOOTNOTES | Options::ENABLE_STRIKETHROUGH;
    let mut rendered = String::new();
    pulldown_cmark::html::push_html(&mut rendered, Parser::new_ext(text, options));
    let clean = ammonia::Builder::default()
        .rm_tags(["img", "math"])
        .clean_content_tags(HashSet::from([
            "script", "style", "iframe", "object", "embed", "form",
        ]))
        .url_schemes(HashSet::from(["http", "https", "mailto"]))
        .link_rel(Some("nofollow noopener noreferrer"))
        .set_tag_attribute_value("a", "target", "_blank")
        .set_tag_attribute_value("pre", "tabindex", "0")
        .clean(&rendered)
        .to_string()
        // The page has its own headings of these levels.
        .replace("<h1>", "<h3>")
        .replace("</h1>", "</h3>")
        .replace("<h2>", "<h3>")
        .replace("</h2>", "</h3>");
    html! { div class="markdown" { (PreEscaped(clean)) } }
}

/// Render a compaction summary with its file lists folded.
pub fn render_compaction(text: &str) -> Markup {
    let (preamble, mut body) = text
        .split_once("\n<summary>\n")
        .and_then(|(preamble, body)| {
            Some((preamble, body.strip_suffix("\n</summary>")?.to_owned()))
        })
        .unwrap_or(("", text.to_owned()));
    let read = take_paths(&mut body, "read-files");
    let modified = take_paths(&mut body, "modified-files");
    html! {
        @if !preamble.is_empty() { (render_markdown(preamble)) }
        (render_markdown(&body))
        @for (title, paths) in [("Read files", read), ("Modified files", modified)] {
            @if let Some(paths) = paths {
                details class="compaction-files" {
                    summary { (title) " · " (paths.len()) @if paths.len() == 1 { " path" } @else { " paths" } }
                    ul tabindex="0" { @for path in paths { li { code { (path) } } } }
                }
            }
        }
    }
}

/// Remove the list of paths in this element from a summary and return it.
fn take_paths(body: &mut String, tag: &str) -> Option<Vec<String>> {
    let open = format!("\n<{tag}>\n");
    let close = format!("\n</{tag}>");
    let start = body.find(&open)?;
    let paths_start = start + open.len();
    let paths_end = paths_start + body[paths_start..].find(&close)?;
    let end = paths_end + close.len();
    if !matches!(body.as_bytes().get(end), None | Some(b'\n')) {
        return None;
    }
    let paths = body[paths_start..paths_end]
        .lines()
        .map(str::trim)
        .filter(|path| !path.is_empty())
        .map(str::to_owned)
        .collect();
    body.replace_range(start..end, "");
    Some(paths)
}

pub fn pretty_json(text: &str) -> String {
    serde_json::from_str::<Value>(text)
        .and_then(|value| serde_json::to_string_pretty(&value))
        .unwrap_or_else(|_| text.to_owned())
}
