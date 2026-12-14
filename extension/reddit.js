// Reads a Reddit thread inside a hidden frame this extension opens, for when the
// server's archive cannot.
(() => {
  // Only frames of this extension's offscreen page: never the user's own tabs.
  if (window.top === window) return;
  if (location.ancestorOrigins?.[0] !== `chrome-extension://${chrome.runtime.id}`) return;
  // The frame's name survives the redirects and reloads Reddit does on the way.
  const key = /^mcp-(\d+)$/.exec(window.name)?.[1];
  if (!key) return;

  const MAX_WAIT = 14000;
  const POLL = 500;
  const STABLE = 2000; // comments arrive after the post
  const turndown = new TurndownService({ headingStyle: "atx", bulletListMarker: "-", codeBlockStyle: "fenced" });
  const body = (root, id) => {
    const element = root.querySelector(`[id="${id}"]`);
    return element ? turndown.turndown(element.innerHTML).trim() : "";
  };
  const absolute = (path) => new URL(path, "https://www.reddit.com").href;

  function thread(post) {
    const attribute = (name) => post.getAttribute(name) || "";
    const comments = [...document.querySelectorAll("shreddit-comment")];
    const lines = comments.map((comment) => {
      const indent = "  ".repeat(Math.min(Number(comment.getAttribute("depth")) || 0, 12));
      const text = body(comment, `${comment.getAttribute("thingid")}-comment-rtjson-content`) || "[removed]";
      const link = absolute(comment.getAttribute("permalink"));
      return `${indent}- [u/${comment.getAttribute("author")}](${link}) · ${text.replace(/\n/g, `\n${indent}  `)}`;
    });
    const linked = attribute("content-href");
    return [
      `# ${attribute("post-title")}`,
      `[Thread](${absolute(attribute("permalink"))}) · u/${attribute("author")}`,
      body(post, `${attribute("id")}-post-rtjson-content`),
      linked.includes(attribute("permalink")) ? "" : linked,
      `Read through a browser: ${comments.length} of ${attribute("comment-count")} comments were on the page.`,
      lines.join("\n"),
    ].filter(Boolean).join("\n\n");
  }

  const started = Date.now();
  let count = -1;
  let changed = started;

  function finish(result) {
    clearInterval(timer);
    chrome.runtime.sendMessage({ type: "ANSWER", key, ...result });
  }

  const timer = setInterval(() => {
    try {
      const post = document.querySelector("shreddit-post[post-title]");
      const comments = document.querySelectorAll("shreddit-comment").length;
      if (comments !== count) {
        count = comments;
        changed = Date.now();
      }
      const expired = Date.now() - started >= MAX_WAIT;
      const expected = Number(post?.getAttribute("comment-count"));
      if (post && (comments > 0 || !expected || expired) && (Date.now() - changed >= STABLE || expired)) {
        finish({ markdown: thread(post) });
      } else if (/blocked by network security/i.test(document.body.innerText)) {
        finish({ error: "Reddit blocked this browser" });
      } else if (expired) {
        finish({ error: "the thread did not load" });
      }
    } catch (error) {
      finish({ error: `extraction: ${error.message}` });
    }
  }, POLL);
})();
