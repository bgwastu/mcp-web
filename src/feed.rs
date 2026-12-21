//! RSS, Atom and JSON Feed as a list, so a source can be followed without searching for it.

use feed_rs::model::Entry;

/// How much of what an entry says is kept. The link leads to the rest.
const TEASER: usize = 300;

/// A feed as lines: its title, then each entry's date, title and link, with the start of
/// what it says. None when the text is not a feed, or has no entries.
pub fn read(body: &[u8]) -> Option<String> {
    if !looks_like_a_feed(body) {
        return None;
    }
    let feed = feed_rs::parser::parse(body).ok()?;
    if feed.entries.is_empty() {
        return None;
    }
    let mut lines = Vec::new();
    if let Some(title) = feed.title.as_ref().map(|t| squash(&t.content))
        && !title.is_empty()
    {
        lines.push(format!("# {title}\n"));
    }
    for entry in &feed.entries {
        lines.push(line(entry));
    }
    Some(lines.join("\n"))
}

/// A glance at the start, so that no page is parsed as XML that is not one.
fn looks_like_a_feed(body: &[u8]) -> bool {
    let start = String::from_utf8_lossy(&body[..body.len().min(2048)]).to_lowercase();
    ["<rss", "<feed", "<rdf:rdf", "jsonfeed.org/version"]
        .iter()
        .any(|mark| start.contains(mark))
}

fn squash(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// The words of some HTML: its markup is dropped, and each block, line break and list item
/// starts a new sentence-sized piece, so words from two of them never run together.
fn words(html: &str) -> String {
    if !html.contains(['<', '&']) {
        return squash(html);
    }
    let mut text = String::with_capacity(html.len());
    let mut rest = html;
    while let Some(open) = rest.find('<') {
        text.push_str(&rest[..open]);
        let Some(close) = rest[open..].find('>') else {
            rest = "";
            break;
        };
        let tag = rest[open + 1..open + close].trim_start_matches('/');
        let name: String = tag
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric())
            .collect::<String>()
            .to_ascii_lowercase();
        // What a script or a style holds is no words.
        if matches!(name.as_str(), "script" | "style") && !rest[open..].starts_with("</") {
            let end = format!("</{name}");
            let skip = rest[open..]
                .to_ascii_lowercase()
                .find(&end)
                .and_then(|at| rest[open + at..].find('>').map(|gt| open + at + gt));
            rest = skip.map_or("", |at| &rest[at + 1..]);
            continue;
        }
        text.push(' ');
        rest = &rest[open + close + 1..];
    }
    text.push_str(rest);
    squash(&unescape(&text))
}

/// The characters HTML writes as `&amp;`, `&#8217;` and the like.
fn unescape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find('&') {
        out.push_str(&rest[..at]);
        rest = &rest[at..];
        let Some(end) = rest.find(';').filter(|&end| end <= 10) else {
            out.push('&');
            rest = &rest[1..];
            continue;
        };
        let name = &rest[1..end];
        let found = match name {
            "amp" => Some('&'),
            "lt" => Some('<'),
            "gt" => Some('>'),
            "quot" => Some('"'),
            "apos" => Some('\''),
            "nbsp" => Some(' '),
            _ => name
                .strip_prefix('#')
                .and_then(|n| match n.strip_prefix(['x', 'X']) {
                    Some(hex) => u32::from_str_radix(hex, 16).ok(),
                    None => n.parse().ok(),
                })
                .and_then(char::from_u32),
        };
        match found {
            Some(c) => {
                out.push(c);
                rest = &rest[end + 1..];
            }
            None => {
                out.push('&');
                rest = &rest[1..];
            }
        }
    }
    out.push_str(rest);
    out
}

/// The start of `text`, ending at a word when there is one in the second half.
fn start_of(text: &str, max: usize) -> String {
    if text.chars().count() <= max {
        return text.to_owned();
    }
    let mut end = text.char_indices().nth(max).map_or(text.len(), |(i, _)| i);
    if let Some(space) = text[..end].rfind(' ').filter(|&i| i >= end / 2) {
        end = space;
    }
    format!("{}…", text[..end].trim_end())
}

fn line(entry: &Entry) -> String {
    let title = entry
        .title
        .as_ref()
        .map(|t| words(&t.content))
        .unwrap_or_default();
    // The page itself, not the replies or an attached file.
    let link = entry
        .links
        .iter()
        .find(|l| matches!(l.rel.as_deref(), None | Some("alternate")))
        .or(entry.links.first())
        .map(|l| l.href.as_str())
        .filter(|href| href.starts_with("http"));
    let date = entry
        .published
        .as_ref()
        .or(entry.updated.as_ref())
        .map(|when| format!("{} · ", when.date()))
        .unwrap_or_default();
    let title = if title.is_empty() {
        "(untitled)"
    } else {
        &title
    };
    let mut text = match link {
        Some(href) => format!("- {date}[{title}]({href})"),
        None => format!("- {date}{title}"),
    };
    let said = entry
        .summary
        .as_ref()
        .map(|t| t.content.as_str())
        .or_else(|| entry.content.as_ref().and_then(|c| c.body.as_deref()))
        .map(words)
        .unwrap_or_default();
    // Some feeds say nothing but the title again.
    if !said.is_empty() && said != title {
        text.push_str(&format!("\n  {}", start_of(&said, TEASER)));
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rss_is_a_list_of_dated_links() {
        let rss = r#"<?xml version="1.0"?><rss version="2.0"><channel><title>Dev Blog</title>
            <item><title>Node.js 26.15.1 fixes a bug</title><link>https://nodejs.org/en/blog/a</link>
              <pubDate>Sat, 20 Dec 2026 10:00:00 GMT</pubDate>
              <description>&lt;p&gt;It affects &lt;a href="/x"&gt;every&lt;/a&gt; release.&lt;/p&gt;</description></item>
            <item><title>No date</title><link>https://nodejs.org/en/blog/b</link></item>
            </channel></rss>"#;
        assert_eq!(
            read(rss.as_bytes()).unwrap(),
            "# Dev Blog\n\n\
             - 2026-12-20 · [Node.js 26.15.1 fixes a bug](https://nodejs.org/en/blog/a)\n  It affects every release.\n\
             - [No date](https://nodejs.org/en/blog/b)"
        );
    }

    #[test]
    fn atom_gives_the_page_and_the_start_of_the_notes() {
        let notes = "word ".repeat(200);
        let atom = format!(
            r#"<?xml version="1.0" encoding="UTF-8"?><feed xmlns="http://www.w3.org/2005/Atom">
            <title>Release notes from tokio</title>
            <entry><title>tokio-1.54.2</title>
              <link rel="alternate" type="text/html" href="https://github.com/tokio-rs/tokio/releases/tag/tokio-1.54.2"/>
              <link rel="replies" href="https://example.com/replies"/>
              <updated>2026-12-11T11:10:00Z</updated>
              <content type="html">&lt;ul&gt;&lt;li&gt;fix {notes}&lt;/li&gt;&lt;/ul&gt;</content></entry></feed>"#
        );
        let text = read(atom.as_bytes()).unwrap();
        let mut lines = text.lines();
        assert_eq!(lines.next(), Some("# Release notes from tokio"));
        lines.next();
        assert_eq!(
            lines.next(),
            Some(
                "- 2026-12-11 · [tokio-1.54.2](https://github.com/tokio-rs/tokio/releases/tag/tokio-1.54.2)"
            )
        );
        let teaser = lines.next().unwrap();
        assert!(teaser.starts_with("  fix word word"), "{teaser}");
        assert!(teaser.ends_with("word…"), "{teaser}");
        assert!(teaser.chars().count() <= TEASER + 4, "{teaser}");
        assert_eq!(lines.next(), None);
    }

    #[test]
    fn json_feed_is_read_too() {
        let json = r#"{"version":"https://jsonfeed.org/version/1.1","title":"Notes","items":[
            {"id":"1","url":"https://example.com/1","title":"First","date_published":"2026-12-19T08:00:00Z","summary":"Short."}]}"#;
        assert_eq!(
            read(json.as_bytes()).unwrap(),
            "# Notes\n\n- 2026-12-19 · [First](https://example.com/1)\n  Short."
        );
    }

    #[test]
    fn what_is_not_a_feed_is_left_alone() {
        assert_eq!(read(b"<html><body><h1>Hello</h1></body></html>"), None);
        assert_eq!(read(b"{\"a\": 1}"), None);
        let sitemap =
            r#"<?xml version="1.0"?><urlset><url><loc>https://example.com/</loc></url></urlset>"#;
        assert_eq!(read(sitemap.as_bytes()), None);
        // A feed with nothing in it has nothing to list.
        let empty = r#"<rss version="2.0"><channel><title>Empty</title></channel></rss>"#;
        assert_eq!(read(empty.as_bytes()), None);
        assert_eq!(read(b""), None);
    }

    #[test]
    fn words_come_without_markup() {
        assert_eq!(
            words(
                "<h2>Added</h2><ul><li>one &amp; two</li><li>it&#8217;s &#x41;</li></ul><p>a<br>b</p>"
            ),
            "Added one & two it\u{2019}s A a b"
        );
        assert_eq!(
            words("<style>p{color:red}</style><p>Hi</p><script>x()</script>"),
            "Hi"
        );
        assert_eq!(words("plain & simple"), "plain & simple");
        assert_eq!(words("a &bogus; b <unclosed"), "a &bogus; b");
        assert_eq!(words(""), "");
    }

    #[test]
    fn the_start_of_a_text_ends_at_a_word() {
        assert_eq!(start_of("short", 10), "short");
        assert_eq!(start_of("one two three four", 12), "one two…");
        assert_eq!(start_of("日本語日本語日本語", 4), "日本語日…");
    }
}
