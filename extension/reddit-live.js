// Reads Reddit through a tab of this browser, as the person signed in to it. Reddit answers
// its own pages, and the threads and lists they load, within a limit it sets for the session
// (100 requests in 10 minutes for threads, a larger one for lists). It answers nothing to a
// request that does not come from one of its pages, so a job runs inside a light Reddit page
// that stays open for a short while.
//
// The server sends names and ids, never an address: what is fetched is built here.

const LIVE_PAGE = "https://www.reddit.com/policies/user-agreement";
const LIVE_IDLE = 45_000;
const LIVE_SORTS = ["hot", "new", "top", "rising", "controversial"];
const LIVE_PERIODS = ["hour", "day", "week", "month", "year", "all"];

let liveTab = null; // id of the tab, while there is one
let liveLast = 0; // when it was last used
let liveQueue = Promise.resolve(); // jobs wait for each other: one tab, one request at a time

/** A request from the server as a plan, or an error when it asks for anything else. */
function livePlan(message) {
  // Only letters and digits go into the address. Comment ids are 13 long now, so the length is no
  // check: a 12 turned every link to a comment away.
  const id = /^[a-z0-9]{1,32}$/i;
  const community = /^[A-Za-z0-9_]{2,21}$/;
  if (message.kind === "thread") {
    if (!id.test(message.post || "") || (message.comment && !id.test(message.comment))) {
      throw new Error("bad thread");
    }
    return { kind: "thread", post: message.post, comment: message.comment || null };
  }
  if (message.kind === "list") {
    const period = message.t ?? null;
    if (!community.test(message.sub || "") || !LIVE_SORTS.includes(message.sort)) throw new Error("bad list");
    if (period !== null && !LIVE_PERIODS.includes(period)) throw new Error("bad list");
    const count = Math.min(Math.max(Math.floor(Number(message.count)) || 25, 1), 100);
    return { kind: "list", sub: message.sub, sort: message.sort, t: period, count };
  }
  throw new Error("bad request");
}

/** Runs inside the Reddit page, so it holds everything it uses. */
async function livePageRead(plan) {
  const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
  const number = (value) => (Number.isFinite(Number(value)) ? Number(value) : 0);
  // The limit on threads, as Reddit reports it with each answer.
  let quota = null;
  const note = (response) => {
    const remaining = parseFloat(response.headers.get("x-ratelimit-remaining"));
    const reset = parseFloat(response.headers.get("x-ratelimit-reset"));
    if (!Number.isNaN(remaining) && !Number.isNaN(reset)) quota = { remaining, reset };
  };
  // Why Reddit said no, as the server reads it.
  const refusal = async (response) => {
    if (response.status === 429) {
      return `reddit_quota:${Math.ceil(parseFloat(response.headers.get("x-ratelimit-reset")) || 60)}`;
    }
    if (response.status === 404) return "reddit_missing";
    if (response.status === 403) {
      if ((response.headers.get("content-type") || "").includes("json")) {
        const reason = await response.json().then((body) => String(body.reason || ""), () => "");
        return `reddit_restricted:${reason}`;
      }
      return "reddit_blocked";
    }
    return `reddit_failed:HTTP ${response.status}`;
  };
  const size = (text) => new TextEncoder().encode(text).length;
  // Comments are kept to what is read, and to what fits one message to the server (1 MB, and
  // JSON can double the size of a text made of line breaks and quotes).
  let room = 450_000;
  const below = (node) =>
    node.kind === "more"
      ? node.data.count || 0
      : 1 + (node.data.replies && node.data.replies.data ? node.data.replies.data.children.reduce((n, c) => n + below(c), 0) : 0);
  const trim = (nodes) =>
    nodes.map((node) => {
      if (node.kind === "more") return { kind: "more", data: { count: node.data.count || 0 } };
      const data = node.data;
      const body = data.body || "";
      if (room <= 0) return { kind: "more", data: { count: below(node) } };
      room -= size(body) + 120;
      const replies = data.replies && data.replies.data ? trim(data.replies.data.children) : [];
      return {
        kind: "t1",
        data: {
          id: data.id,
          author: data.author,
          score: data.score,
          body,
          created_utc: data.created_utc,
          replies: { data: { children: replies } },
        },
      };
    });

  try {
    if (plan.kind === "thread") {
      const path = plan.comment
        ? `/comments/${plan.post}/_/${plan.comment}.json?limit=500&context=3&raw_json=1`
        : `/comments/${plan.post}.json?limit=500&raw_json=1`;
      const response = await fetch(path);
      note(response);
      if (!response.ok) return { error: await refusal(response), quota };
      const listing = await response.json();
      const post = listing[0].data.children[0].data;
      room -= size(post.selftext || "");
      return {
        ok: {
          kind: "thread",
          post: {
            id: post.id,
            title: post.title,
            subreddit: post.subreddit,
            author: post.author,
            created_utc: post.created_utc,
            selftext: post.selftext || "",
            is_self: post.is_self,
            url: post.url,
            score: post.score,
            num_comments: post.num_comments,
          },
          comments: trim(listing[1].data.children),
        },
        quota,
      };
    }

    // A list comes from the page Reddit loads more posts with, which answers for every sort.
    const posts = [];
    const seen = new Set();
    const sort = plan.sort;
    let next = `/svc/shreddit/community-more-posts/${sort}/?name=${plan.sub}${plan.t ? `&t=${plan.t.toUpperCase()}` : ""}`;
    let first = true;
    for (let page = 0; next && page < 5 && posts.length < plan.count; page++) {
      if (!first) await sleep(1500);
      first = false;
      const response = await fetch(next);
      if (!response.ok) {
        if (posts.length === 0 && !["top", "controversial"].includes(sort)) return { error: await refusal(response), quota };
        break;
      }
      const text = await response.text();
      // Reddit also answers a request it does not trust with a page that says so.
      if (/Prove your humanity|blocked by network security/i.test(text.slice(0, 20_000))) {
        return { error: "reddit_blocked", quota };
      }
      const doc = new DOMParser().parseFromString(text, "text/html");
      for (const element of doc.querySelectorAll("shreddit-post")) {
        const id = (element.getAttribute("id") || "").replace(/^t3_/, "");
        const title = element.getAttribute("post-title") || "";
        if (!id || !title || seen.has(id)) continue;
        seen.add(id);
        posts.push({
          id,
          title,
          score: number(element.getAttribute("score")),
          comments: number(element.getAttribute("comment-count")),
          created: Math.round(Date.parse(element.getAttribute("created-timestamp") || "") / 1000) || 0,
          author: element.getAttribute("author") || "",
          sub: element.getAttribute("subreddit-name") || plan.sub,
        });
      }
      next = [...doc.querySelectorAll("faceplate-partial")]
        .map((partial) => partial.getAttribute("src") || "")
        .find((src) => src.startsWith("/svc/shreddit/community-more-posts/") && src.includes("after="));
    }
    let source = "page";
    // If the page gave nothing, Reddit's list for these two sorts still answers as data.
    if (posts.length === 0 && ["top", "controversial"].includes(sort)) {
      const response = await fetch(`/r/${plan.sub}/${sort}.json?limit=${plan.count}${plan.t ? `&t=${plan.t}` : ""}&raw_json=1`);
      note(response);
      if (!response.ok) return { error: await refusal(response), quota };
      for (const child of (await response.json()).data.children) {
        const data = child.data;
        posts.push({
          id: data.id,
          title: data.title,
          score: data.score,
          comments: data.num_comments,
          created: data.created_utc,
          author: data.author,
          sub: data.subreddit,
        });
      }
      source = "json";
    }
    return { ok: { kind: "list", sub: plan.sub, sort, t: plan.t, source, posts: posts.slice(0, plan.count) }, quota };
  } catch (error) {
    return { error: `reddit_failed:${String(error && error.message ? error.message : error).slice(0, 100)}`, quota };
  }
}

function liveTabLoaded(id, limit) {
  const until = Date.now() + limit;
  return new Promise((resolve, reject) => {
    const look = async () => {
      const tab = await chrome.tabs.get(id).catch(() => null);
      if (tab === null) reject(new Error("the Reddit tab was closed"));
      else if (tab.status === "complete") resolve();
      else if (Date.now() > until) reject(new Error("the Reddit page did not load"));
      else setTimeout(look, 250);
    };
    look();
  });
}

async function liveTabReady() {
  if (liveTab !== null) {
    const tab = await chrome.tabs.get(liveTab).catch(() => null);
    if (tab !== null && tab.status === "complete") return liveTab;
    if (tab !== null) await chrome.tabs.remove(liveTab).catch(() => {});
    liveTab = null;
  }
  const tab = await chrome.tabs.create({ url: LIVE_PAGE, active: false });
  liveTab = tab.id;
  await liveTabLoaded(tab.id, 20_000);
  return tab.id;
}

/** Closes the tab once it has had no use for a while. */
function liveTabIdle() {
  if (liveTab !== null && Date.now() - liveLast > LIVE_IDLE) {
    chrome.tabs.remove(liveTab).catch(() => {});
    liveTab = null;
  }
}

chrome.tabs.onRemoved.addListener((id) => {
  if (id === liveTab) liveTab = null;
});

/** What Reddit gave for one job: `{ok, quota}` or `{error, quota}`. */
function liveRead(message) {
  const plan = livePlan(message);
  const run = async () => {
    try {
      const target = { tabId: await liveTabReady() };
      const [injection] = await chrome.scripting.executeScript({ target, func: livePageRead, args: [plan] });
      return injection?.result ?? { error: "reddit_failed:the page gave no answer" };
    } catch (error) {
      // A tab that failed once is not trusted again.
      if (liveTab !== null) chrome.tabs.remove(liveTab).catch(() => {});
      liveTab = null;
      return { error: `reddit_failed:${String(error.message).slice(0, 100)}` };
    } finally {
      liveLast = Date.now();
    }
  };
  const result = liveQueue.then(run);
  liveQueue = result;
  return result;
}

if (typeof module !== "undefined") module.exports = { livePlan, livePageRead, liveRead, liveTabIdle };
