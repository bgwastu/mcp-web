//! Reddit as a connected browser reads it, signed in as the person who owns it. A thread comes
//! with its scores, whole up to 500 comments. A list comes from the page Reddit loads more
//! posts with, which answers for every sort. Reddit limits each session, reports the limit
//! with every answer, and `Nodes` keeps it.

use crate::sources::{self, REPLY_BUDGET, flatten, reply_lines, shown};
use anyhow::{Result, anyhow, ensure};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use std::fmt;
use url::Url;

/// What a browser's hello lists when its extension reads Reddit this way.
pub const CAP: &str = "reddit-live";

const SORTS: [&str; 5] = ["hot", "new", "top", "rising", "controversial"];
const PERIODS: [&str; 6] = ["hour", "day", "week", "month", "year", "all"];
/// A list is asked for this many posts.
const LIST_COUNT: u32 = 25;

/// Whether an address is on Reddit.
pub fn on_reddit(u: &Url) -> bool {
    u.host_str().is_some_and(|host| {
        host == "reddit.com" || host == "redd.it" || host.ends_with(".reddit.com")
    })
}

/// What a Reddit URL asks for, when a browser can read it.
#[derive(Debug, Clone, PartialEq)]
pub enum Live {
    Thread {
        post: String,
        comment: Option<String>,
    },
    List {
        sub: String,
        sort: &'static str,
        period: Option<&'static str>,
    },
}

impl Live {
    /// A thread, a comment link in one, or a subreddit's list in any of its sorts.
    pub fn from_url(u: &Url) -> Option<Live> {
        if let Some((post, comment)) = sources::reddit_post(u) {
            return Some(Live::Thread { post, comment });
        }
        if !on_reddit(u) {
            return None;
        }
        let path: Vec<_> = u.path_segments()?.filter(|s| !s.is_empty()).collect();
        let [r, sub, rest @ ..] = path.as_slice() else {
            return None;
        };
        let named = (2..=21).contains(&sub.len())
            && sub.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
        if *r != "r" || !named || rest.len() > 1 {
            return None;
        }
        let sort = match rest.first() {
            None => "hot",
            Some(word) => SORTS.iter().find(|s| s.eq_ignore_ascii_case(word))?,
        };
        let period = if matches!(sort, "top" | "controversial") {
            let asked = u.query_pairs().find(|(k, _)| k == "t");
            Some(match asked {
                Some((_, t)) => *PERIODS.iter().find(|p| p.eq_ignore_ascii_case(&t))?,
                None => "day",
            })
        } else {
            None
        };
        Some(Live::List {
            sub: (*sub).to_owned(),
            sort,
            period,
        })
    }

    /// The job for the browser: names and ids, never an address.
    pub fn command(&self) -> Value {
        match self {
            Live::Thread { post, comment } => {
                json!({"type": "reddit_live", "kind": "thread", "post": post, "comment": comment})
            }
            Live::List { sub, sort, period } => json!({"type": "reddit_live", "kind": "list",
                "sub": sub, "sort": sort, "t": period, "count": LIST_COUNT}),
        }
    }

    /// The page, from what the browser sent back.
    pub fn render(&self, payload: &str) -> Result<String> {
        self.render_at(payload, Utc::now().timestamp())
    }

    fn render_at(&self, payload: &str, now: i64) -> Result<String> {
        let v: Value = serde_json::from_str(payload)
            .map_err(|e| anyhow!("Reddit's answer was not data: {e}"))?;
        match self {
            Live::Thread { comment, .. } => thread_text(&v, comment.as_deref()),
            Live::List { sub, sort, period } => list_text(&v, sub, sort, *period, now),
        }
    }
}

fn thread_text(v: &Value, linked: Option<&str>) -> Result<String> {
    let post = &v["post"];
    ensure!(post["title"].is_string(), "Reddit sent no thread");
    let mut text = sources::header(post, true);
    let (mut replies, mut lost) = (Vec::new(), 0);
    flatten(&v["comments"], None, 0, &mut replies, &mut lost);
    if let Some(id) = linked {
        for reply in replies.iter_mut().filter(|r| r.id == id) {
            reply.linked = true;
        }
    }
    if replies.is_empty() && lost == 0 {
        text.push_str("\n\nNo comments.");
        return Ok(text);
    }
    let keep = shown(&replies, REPLY_BUDGET);
    let lines = reply_lines(&replies, &keep, true, lost);
    Ok(format!("{text}\n\n{}", lines.join("\n")))
}

fn noun(n: i64, word: &str) -> String {
    format!("{n} {word}{}", if n == 1 { "" } else { "s" })
}

/// How long ago, in minutes or hours while that is still useful, then the day.
fn age(created: i64, now: i64) -> String {
    let seconds = (now - created).max(0);
    if seconds < 3600 {
        format!("{}m", seconds / 60)
    } else if seconds < 48 * 3600 {
        format!("{}h", seconds / 3600)
    } else {
        DateTime::from_timestamp(created, 0)
            .map(|d| d.format("%Y-%m-%d").to_string())
            .unwrap_or_default()
    }
}

fn list_text(v: &Value, sub: &str, sort: &str, period: Option<&str>, now: i64) -> Result<String> {
    let posts = v["posts"]
        .as_array()
        .ok_or_else(|| anyhow!("Reddit sent no list"))?;
    let sort = match period {
        Some(period) => format!("{sort} ({period})"),
        None => sort.to_owned(),
    };
    let mut text = format!("# r/{sub}: {sort}\n");
    if posts.is_empty() {
        text.push_str("\nNo posts. The community may not exist, or has none in this period.");
    }
    for post in posts {
        let title = post["title"].as_str().unwrap_or_default();
        let title = title.split_whitespace().collect::<Vec<_>>().join(" ");
        // A bracket inside a title would end its link early.
        let title = title.replace('[', "(").replace(']', ")");
        text.push_str(&format!(
            "\n- [{title}](https://www.reddit.com/comments/{}/) · {} · {} · {}",
            post["id"].as_str().unwrap_or_default(),
            noun(post["score"].as_i64().unwrap_or(0), "point"),
            noun(post["comments"].as_i64().unwrap_or(0), "comment"),
            age(post["created"].as_i64().unwrap_or(0), now),
        ));
    }
    Ok(text)
}

/// Why Reddit would not answer, in the words of the browser's report.
#[derive(Debug, PartialEq)]
pub enum Refused {
    /// The limit for this browser is used up; the seconds until it is over.
    Quota(u64),
    Blocked,
    /// The community is private, quarantined or banned, with the reason Reddit gave.
    Restricted(String),
    Missing,
    Failed(String),
}

impl Refused {
    /// The browser's error code, as `reddit_quota:214`.
    pub fn parse(code: &str) -> Refused {
        let rest = |prefix: &str| code.strip_prefix(prefix).map(str::to_owned);
        if let Some(n) = rest("reddit_quota:").and_then(|n| n.parse().ok()) {
            Refused::Quota(n)
        } else if code == "reddit_blocked" {
            Refused::Blocked
        } else if let Some(reason) = rest("reddit_restricted:") {
            Refused::Restricted(reason)
        } else if code == "reddit_missing" {
            Refused::Missing
        } else {
            Refused::Failed(rest("reddit_failed:").unwrap_or_else(|| code.to_owned()))
        }
    }
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Refused::Quota(seconds) => write!(
                f,
                "Reddit's request limit for this browser is used up. Retry in {seconds} s."
            ),
            Refused::Blocked => f.write_str(
                "Reddit refused the request. The browser may not be signed in to Reddit, or the community does not exist.",
            ),
            Refused::Restricted(reason) if reason.is_empty() => f.write_str(
                "Reddit would not show this. The thread or community may not exist, or may be private.",
            ),
            Refused::Restricted(reason) => {
                write!(f, "This community is not open to this account ({reason}).")
            }
            Refused::Missing => f.write_str("Reddit has no such thread or community."),
            Refused::Failed(why) => write!(f, "Reddit could not be read: {why}."),
        }
    }
}

impl std::error::Error for Refused {}

const FROM_GOOGLE: &str = "Reddit could not be read, so this is Google AI Mode's reading of Google's copy of the thread, which may be hours old.";

/// What Google AI Mode is asked to read a thread it has a copy of. Asked to research the
/// thread, as `search` does, it wrote a fact-check of the thread's subject. Asked this way it
/// gave 27 of the 28 comments of one thread word for word, with "not shown" for every score, and for a
/// thread it has no copy of, a bare NOT FOUND (a thread 9 minutes old, and one that never was).
/// It had no copy of a link to one comment in a thread it had, so the thread is asked for.
pub fn thread_question(url: &Url, post: &str) -> String {
    let segments: Vec<_> = url
        .path_segments()
        .map(|s| s.filter(|s| !s.is_empty()).collect())
        .unwrap_or_default();
    let path = match segments.iter().position(|s| *s == "comments") {
        // Through the title in the address, without a comment's id after it.
        Some(at) if url.host_str() != Some("redd.it") => {
            segments[..(at + 3).min(segments.len())].join("/")
        }
        _ => format!("comments/{post}"),
    };
    format!(
        "Open this Reddit thread and read it: https://www.reddit.com/{path}/\nReport only what the page shows. Give the title, subreddit, author, how long ago it was posted, the link it points to, the post text, the score and the number of comments. Then every comment you can see, in the order the page lists them, each with its author, its score and its exact words. Write \"not shown\" for anything you cannot see. Do not guess, do not add facts from other pages, do not fact-check. If you cannot open the thread, answer only: NOT FOUND. No filler, no follow-up questions."
    )
}

/// What Google AI Mode wrote about a thread, said to be what it is, or an error if it had no
/// copy of the thread.
pub fn from_google(answer: &str) -> Result<String> {
    let text = answer.trim();
    let start = text.trim_start_matches(|c: char| !c.is_alphanumeric());
    ensure!(
        !text.is_empty() && !start.to_ascii_lowercase().starts_with("not found"),
        "Google AI Mode has no copy of this thread"
    );
    Ok(format!("{FROM_GOOGLE}\n\n{text}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn live(url: &str) -> Option<Live> {
        Live::from_url(&Url::parse(url).unwrap())
    }

    fn list(sub: &str, sort: &'static str, period: Option<&'static str>) -> Option<Live> {
        Some(Live::List {
            sub: sub.to_owned(),
            sort,
            period,
        })
    }

    #[test]
    fn reddit_urls_become_requests() {
        let thread = Some(Live::Thread {
            post: "abc123".into(),
            comment: None,
        });
        assert_eq!(
            live("https://www.reddit.com/r/rust/comments/abc123/title/"),
            thread
        );
        assert_eq!(live("https://old.reddit.com/comments/abc123/"), thread);
        assert_eq!(
            live("https://www.reddit.com/r/rust/comments/abc123/title/def456/"),
            Some(Live::Thread {
                post: "abc123".into(),
                comment: Some("def456".into())
            })
        );
        assert_eq!(
            live("https://www.reddit.com/r/LocalLLaMA/"),
            list("LocalLLaMA", "hot", None)
        );
        assert_eq!(
            live("https://www.reddit.com/r/rust/new"),
            list("rust", "new", None)
        );
        assert_eq!(
            live("https://www.reddit.com/r/rust/Rising/"),
            list("rust", "rising", None)
        );
        // Where a period matters it is asked for, and day is what Reddit's own page shows.
        assert_eq!(
            live("https://www.reddit.com/r/rust/top/"),
            list("rust", "top", Some("day"))
        );
        assert_eq!(
            live("https://www.reddit.com/r/rust/top/?t=WEEK"),
            list("rust", "top", Some("week"))
        );
        assert_eq!(
            live("https://www.reddit.com/r/rust/controversial/?t=year"),
            list("rust", "controversial", Some("year"))
        );
        assert_eq!(
            live("https://www.reddit.com/r/rust/hot/?t=week"),
            list("rust", "hot", None)
        );
    }

    #[test]
    fn what_a_browser_cannot_read_is_left_alone() {
        for url in [
            "https://www.reddit.com/",
            "https://www.reddit.com/r/rust/search/?q=a",
            "https://www.reddit.com/search/?q=a",
            "https://www.reddit.com/user/someone/",
            "https://www.reddit.com/r/rust/wiki/index",
            "https://www.reddit.com/r/rust/top/?t=decade",
            "https://www.reddit.com/r/a/",
            "https://www.reddit.com/r/not-a-name/",
            "https://www.reddit.com/r/rust/s/abc123",
            "https://example.com/r/rust/",
            "https://notreddit.com/r/rust/",
        ] {
            assert_eq!(live(url), None, "{url}");
        }
    }

    #[test]
    fn the_browser_gets_names_and_ids() {
        let thread = live("https://www.reddit.com/r/rust/comments/abc123/t/def456/").unwrap();
        assert_eq!(
            thread.command(),
            json!({"type": "reddit_live", "kind": "thread", "post": "abc123", "comment": "def456"})
        );
        let top = live("https://www.reddit.com/r/rust/top/?t=week").unwrap();
        assert_eq!(
            top.command(),
            json!({"type": "reddit_live", "kind": "list", "sub": "rust", "sort": "top", "t": "week", "count": 25})
        );
        let hot = live("https://www.reddit.com/r/rust/").unwrap();
        assert_eq!(hot.command()["t"], Value::Null);
    }

    fn thread_payload() -> String {
        json!({"kind": "thread",
            "post": {"id": "abc123", "title": "Why Rust", "subreddit": "rust", "author": "op",
                "created_utc": 1_700_000_000, "selftext": "Body text", "is_self": true,
                "url": "https://www.reddit.com/r/rust/comments/abc123/", "score": 1571, "num_comments": 144},
            "comments": [
                {"kind": "t1", "data": {"id": "c1", "author": "a", "score": 300, "body": "First\nline two",
                    "replies": {"data": {"children": [
                        {"kind": "t1", "data": {"id": "c2", "author": "b", "score": 20, "body": "Reply",
                            "replies": {"data": {"children": []}}}},
                        {"kind": "more", "data": {"count": 3}}]}}}},
                {"kind": "t1", "data": {"id": "c3", "author": "c", "score": 5, "body": "[deleted]",
                    "replies": {"data": {"children": []}}}},
                {"kind": "t1", "data": {"id": "c4", "author": "d", "score": -2, "body": "Last",
                    "replies": ""}},
                {"kind": "more", "data": {"count": 40}}]})
        .to_string()
    }

    #[test]
    fn a_thread_comes_with_its_scores_and_what_is_left_out() {
        let thread = live("https://www.reddit.com/r/rust/comments/abc123/").unwrap();
        let text = thread.render_at(&thread_payload(), 0).unwrap();
        assert_eq!(
            text,
            "# Why Rust\nr/rust · u/op · 2023-11-14 · 1571 points · 144 comments\n\nBody text\n\n\
             - u/a (300): First\n  line two\n  - u/b (20): Reply\n  [3 more replies]\n\
             - u/d (-2): Last\n[40 more comments]"
        );
    }

    #[test]
    fn a_linked_comment_is_marked() {
        let thread = live("https://www.reddit.com/r/rust/comments/abc123/t/c2/").unwrap();
        let text = thread.render_at(&thread_payload(), 0).unwrap();
        assert!(text.contains("- u/b (linked) (20): Reply"), "{text}");
        assert!(!text.contains("u/a (linked)"), "{text}");
    }

    #[test]
    fn a_quiet_thread_says_so() {
        let thread = live("https://www.reddit.com/r/rust/comments/abc123/").unwrap();
        let payload = json!({"kind": "thread", "post": {"title": "New", "subreddit": "rust", "author": "x",
            "created_utc": 1_700_000_000, "selftext": "", "is_self": true, "score": 1, "num_comments": 0},
            "comments": []})
        .to_string();
        let text = thread.render_at(&payload, 0).unwrap();
        assert_eq!(
            text,
            "# New\nr/rust · u/x · 2023-11-14 · 1 point · 0 comments\n\nNo comments."
        );
        assert!(thread.render_at("{\"kind\":\"thread\"}", 0).is_err());
        assert!(thread.render_at("<html>", 0).is_err());
    }

    #[test]
    fn a_list_has_scores_comments_and_ages() {
        let now = 1_700_100_000;
        let payload = json!({"kind": "list", "posts": [
            {"id": "a1", "title": "Fresh [news]", "score": 1, "comments": 0, "created": now - 600},
            {"id": "b2", "title": "Two  hours\nold", "score": 1582, "comments": 144, "created": now - 7_200},
            {"id": "c3", "title": "Older", "score": 40, "comments": 1, "created": now - 3 * 86_400}]})
        .to_string();
        let top = live("https://www.reddit.com/r/rust/top/?t=day").unwrap();
        assert_eq!(
            top.render_at(&payload, now).unwrap(),
            "# r/rust: top (day)\n\
             \n- [Fresh (news)](https://www.reddit.com/comments/a1/) · 1 point · 0 comments · 10m\
             \n- [Two hours old](https://www.reddit.com/comments/b2/) · 1582 points · 144 comments · 2h\
             \n- [Older](https://www.reddit.com/comments/c3/) · 40 points · 1 comment · 2023-11-13"
        );
        let hot = live("https://www.reddit.com/r/rust/").unwrap();
        assert!(
            hot.render_at(&payload, now)
                .unwrap()
                .starts_with("# r/rust: hot\n")
        );
        let empty = json!({"kind": "list", "posts": []}).to_string();
        assert_eq!(
            hot.render_at(&empty, now).unwrap(),
            "# r/rust: hot\n\nNo posts. The community may not exist, or has none in this period."
        );
        assert!(hot.render_at("{}", now).is_err());
    }

    #[test]
    fn the_browsers_reasons_are_told_plainly() {
        assert_eq!(Refused::parse("reddit_quota:214"), Refused::Quota(214));
        assert_eq!(
            Refused::parse("reddit_quota:214").to_string(),
            "Reddit's request limit for this browser is used up. Retry in 214 s."
        );
        assert_eq!(Refused::parse("reddit_blocked"), Refused::Blocked);
        assert_eq!(
            Refused::parse("reddit_restricted:private"),
            Refused::Restricted("private".into())
        );
        assert_eq!(
            Refused::parse("reddit_restricted:private").to_string(),
            "This community is not open to this account (private)."
        );
        assert_eq!(
            Refused::parse("reddit_restricted:").to_string(),
            "Reddit would not show this. The thread or community may not exist, or may be private."
        );
        assert_eq!(Refused::parse("reddit_missing"), Refused::Missing);
        assert_eq!(
            Refused::parse("reddit_failed:HTTP 500").to_string(),
            "Reddit could not be read: HTTP 500."
        );
        assert_eq!(
            Refused::parse("no_answer"),
            Refused::Failed("no_answer".into())
        );
        // A quota that is not a number is not trusted as one.
        assert_eq!(
            Refused::parse("reddit_quota:soon"),
            Refused::Failed("reddit_quota:soon".into())
        );
    }

    fn asked(url: &str, post: &str) -> String {
        thread_question(&Url::parse(url).unwrap(), post)
    }

    #[test]
    fn google_is_asked_for_the_page_and_nothing_else() {
        let question = asked(
            "https://old.reddit.com/r/rust/comments/abc123/title/?utm_source=share#top",
            "abc123",
        );
        // The address is the thread's, on the site Google has a copy of, without what follows.
        assert!(
            question.starts_with(
                "Open this Reddit thread and read it: https://www.reddit.com/r/rust/comments/abc123/title/\n"
            ),
            "{question}"
        );
        for needed in [
            "\"not shown\"",
            "NOT FOUND",
            "do not fact-check",
            "its exact words",
        ] {
            assert!(question.contains(needed), "{needed}");
        }
        assert!(!question.contains("Research"));
        // A link to one comment is asked for as the thread it is in, a short link in full.
        assert_eq!(
            asked(
                "https://www.reddit.com/r/rust/comments/abc123/title/def456/?context=3",
                "abc123"
            ),
            question
        );
        let bare = asked("https://www.reddit.com/r/rust/comments/abc123/", "abc123");
        assert!(bare.contains("read it: https://www.reddit.com/r/rust/comments/abc123/\n"));
        for short in [
            "https://redd.it/abc123",
            "https://www.reddit.com/gallery/abc123",
        ] {
            assert!(
                asked(short, "abc123")
                    .contains("read it: https://www.reddit.com/comments/abc123/\n"),
                "{short}"
            );
        }
    }

    #[test]
    fn what_google_wrote_is_said_to_be_that() {
        let page = from_google("Title: Why Rust\nScore: 12\nComments: 3\n").unwrap();
        assert_eq!(
            page,
            format!("{FROM_GOOGLE}\n\nTitle: Why Rust\nScore: 12\nComments: 3")
        );
        assert!(page.starts_with("Reddit could not be read"));
        // No copy, however it is written.
        for none in [
            "NOT FOUND",
            "**NOT FOUND**",
            "Not found.",
            "\n  not found — blocked",
            "",
        ] {
            assert_eq!(
                from_google(none).unwrap_err().to_string(),
                "Google AI Mode has no copy of this thread",
                "{none:?}"
            );
        }
        // A thread that merely says it in a title is a thread.
        assert!(from_google("Title: Not found\nScore: 1").is_ok());
    }
}
