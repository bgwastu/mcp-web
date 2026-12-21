// Holds the connection to the MCP Web server and runs its searches in hidden frames and its
// Reddit reads in a tab (see reddit-live.js), or in a hidden frame for a server that is older.
importScripts("reddit-live.js");

const PING = 20_000; // also keeps the service worker alive (Chrome 116+)
const JOB_LIMIT = 85_000;

let socket = null;
let ping = null;
let retry = null;
let delay = 1000;
let state = "disconnected"; // disconnected | connecting | connected | unauthorized
let googleJob = null; // Only one Google search can run alongside Reddit reads.
const jobs = new Map(); // job id -> timeout

const settings = () => chrome.storage.local.get(["server", "token", "id", "name", "rejected"]);

function send(message) {
  if (socket?.readyState === WebSocket.OPEN) socket.send(JSON.stringify(message));
}

async function connect() {
  const { server, token, id, name, rejected } = await settings();
  if (!server || !token) return;
  if (rejected) {
    state = "unauthorized";
    return;
  }
  if (socket && socket.readyState <= WebSocket.OPEN) return;
  clearTimeout(retry);
  state = "connecting";
  const url = new URL("/ext", server);
  url.protocol = url.protocol === "http:" ? "ws:" : "wss:";
  const current = (socket = new WebSocket(url));
  current.onopen = () => {
    send({ type: "hello", token, id, name, version: chrome.runtime.getManifest().version, caps: ["reddit-live"] });
    clearInterval(ping);
    ping = setInterval(() => send({ type: "ping" }), PING);
  };
  current.onmessage = ({ data }) => {
    if (current !== socket) return;
    const message = JSON.parse(data);
    if (message.type === "ready") {
      state = "connected";
      delay = 1000;
    } else if (message.type === "search") {
      const query = new URLSearchParams({ q: message.query, udm: "50", hl: "en" });
      googleJob = message.job;
      open(message.job, `https://www.google.com/search?${query}#_oq=${message.job}`);
    } else if (message.type === "reddit") {
      // Only ids are accepted, so the server cannot send this browser anywhere else.
      const ids = [message.post, message.comment].filter(Boolean);
      if (ids.every((id) => /^[a-z0-9]+$/i.test(id))) {
        const path = message.comment ? `${message.post}/_/${message.comment}` : message.post;
        open(message.job, `https://www.reddit.com/comments/${path}/`);
      }
    } else if (message.type === "reddit_live") {
      send({ type: "ack", job: message.job });
      jobs.set(message.job, setTimeout(() => finish(message.job, { error: "no_answer" }), JOB_LIMIT));
      Promise.resolve()
        .then(() => liveRead(message))
        .then(({ ok, error, quota }) => {
          const text = error ? "" : JSON.stringify(ok);
          // The server takes a message of 1 MB.
          if (new TextEncoder().encode(text).length > 900_000) finish(message.job, { error: "reddit_failed:the answer was too large", quota });
          else finish(message.job, error ? { error, quota } : { markdown: text, quota });
        })
        .catch((error) => finish(message.job, { error: `reddit_failed:${String(error.message).slice(0, 100)}` }));
    } else if (message.type === "cancel") {
      close(message.job);
    }
  };
  current.onclose = async (event) => {
    if (current !== socket) return;
    socket = null;
    clearInterval(ping);
    for (const job of [...jobs.keys()]) close(job);
    if (event.code === 4001) {
      // Retrying a refused token is pointless until the user connects again.
      state = "unauthorized";
      await chrome.storage.local.set({ rejected: true });
      return;
    }
    state = "disconnected";
    retry = setTimeout(connect, delay);
    delay = Math.min(delay * 2, 30_000);
  };
}

function disconnect() {
  const old = socket;
  socket = null;
  clearTimeout(retry);
  clearInterval(ping);
  old?.close();
  for (const job of [...jobs.keys()]) close(job);
  state = "disconnected";
}

let preparing = null;
function prepare() {
  preparing ??= (async () => {
    // Google refuses to be framed. Lift that only for frames outside any tab, which
    // are the ones in this extension's offscreen page.
    const unframe = [
      { header: "x-frame-options", operation: "remove" },
      { header: "content-security-policy", operation: "remove" },
    ];
    await chrome.declarativeNetRequest.updateSessionRules({
      removeRuleIds: [1, 2],
      addRules: [{
        id: 1,
        action: {
          type: "modifyHeaders",
          responseHeaders: unframe,
        },
        condition: {
          requestDomains: ["www.google.com"],
          resourceTypes: ["sub_frame"],
          tabIds: [chrome.tabs.TAB_ID_NONE],
        },
      }, {
        // Reddit threads are public, so the page is asked for without cookies.
        id: 2,
        action: {
          type: "modifyHeaders",
          requestHeaders: [{ header: "cookie", operation: "remove" }],
          responseHeaders: unframe,
        },
        condition: {
          requestDomains: ["www.reddit.com"],
          resourceTypes: ["sub_frame"],
          tabIds: [chrome.tabs.TAB_ID_NONE],
        },
      }],
    });
    if (!(await chrome.offscreen.hasDocument())) {
      await chrome.offscreen.createDocument({
        url: "offscreen.html",
        reasons: ["DOM_SCRAPING"],
        justification: "Read search answers and Reddit threads without opening a tab.",
      });
    }
  })().finally(() => (preparing = null));
  return preparing;
}

async function open(job, url) {
  send({ type: "ack", job });
  jobs.set(job, setTimeout(() => finish(job, { error: "no_answer" }), JOB_LIMIT));
  try {
    await prepare();
    if (!jobs.has(job)) return;
    await chrome.runtime.sendMessage({ target: "offscreen", type: "OPEN_FRAME", key: String(job), url });
  } catch (error) {
    finish(job, { error: `browser: ${error.message}` });
  }
}

function close(job) {
  if (googleJob === job) googleJob = null;
  clearTimeout(jobs.get(job));
  if (!jobs.delete(job)) return;
  chrome.runtime.sendMessage({ target: "offscreen", type: "CLOSE_FRAME", key: String(job) }).catch(() => {});
}

function finish(job, { markdown = "", citations = [], error = null, quota = null }) {
  if (!jobs.has(job)) return;
  send({ type: "result", job, markdown, citations, error, quota });
  close(job);
}

// A CAPTCHA waits for the person. The page to solve it on is kept until Google answers
// again or it is solved, and the toolbar icon asks for it meanwhile.
const sorryPage = (url) => {
  try {
    const page = new URL(url);
    return page.origin === "https://www.google.com" && page.pathname.startsWith("/sorry") ? page.href : null;
  } catch {
    return null;
  }
};

async function waitForCaptcha(page) {
  if (page) {
    await chrome.storage.session.set({ captcha: page });
    chrome.action.setBadgeBackgroundColor({ color: "#b53144" });
    chrome.action.setBadgeText({ text: "!" });
  } else {
    await chrome.storage.session.remove(["captcha", "solving"]);
    chrome.action.setBadgeText({ text: "" });
  }
}

// The CAPTCHA is solved when its tab moves on to Google's own pages.
chrome.tabs.onUpdated.addListener(async (tabId, { url }) => {
  if (!url) return;
  const { solving } = await chrome.storage.session.get("solving");
  const page = new URL(url);
  if (tabId !== solving || page.origin !== "https://www.google.com" || page.pathname.startsWith("/sorry")) return;
  send({ type: "solved" });
  await waitForCaptcha(null);
});
chrome.tabs.onRemoved.addListener(async (tabId) => {
  const { solving } = await chrome.storage.session.get("solving");
  if (tabId === solving) await chrome.storage.session.remove("solving");
});

chrome.runtime.onMessage.addListener((message, sender, sendResponse) => {
  if (sender.id !== chrome.runtime.id || message?.target === "offscreen") return;
  if (message.type === "ANSWER") {
    // Google can drop the URL fragment on the way to a CAPTCHA.
    const captcha = message.error === "captcha";
    const job = message.key ? Number(message.key) : captcha ? googleJob : null;
    if (!jobs.has(job)) return;
    if (captcha) {
      if (job !== googleJob) return;
      const page = sorryPage(message.url);
      if (page) waitForCaptcha(page);
    } else if (job === googleJob && !message.error) {
      waitForCaptcha(null);
    }
    finish(job, message);
    return;
  }
  // Everything below is for the popup, not for scripts inside web pages.
  if (sender.tab || sender.url !== chrome.runtime.getURL("popup.html")) return;
  (async () => {
    if (message.type === "CONNECT") {
      const { id, rejected } = await settings();
      await chrome.storage.local.set({
        server: message.server,
        token: message.token,
        name: message.name,
        id: rejected || !id ? crypto.randomUUID() : id,
        rejected: false,
      });
      disconnect();
      await connect();
    } else if (message.type === "DISCONNECT") {
      const { rejected } = await settings();
      await chrome.storage.local.remove(rejected ? ["server", "token", "rejected", "id"] : ["server", "token", "rejected"]);
      disconnect();
    } else if (message.type === "SOLVE") {
      const { captcha } = await chrome.storage.session.get("captcha");
      if (captcha) {
        const tab = await chrome.tabs.create({ url: captcha });
        await chrome.storage.session.set({ solving: tab.id });
      }
    }
    const { server, name, rejected } = await settings();
    const { captcha } = await chrome.storage.session.get("captcha");
    sendResponse({ state: rejected ? "unauthorized" : state, server, name, captcha: Boolean(captcha) });
  })();
  return true;
});

chrome.alarms.onAlarm.addListener(() => {
  liveTabIdle();
  connect();
});
chrome.alarms.get("wake").then((alarm) => alarm || chrome.alarms.create("wake", { periodInMinutes: 0.5 }));
chrome.runtime.onStartup.addListener(connect);
chrome.runtime.onInstalled.addListener(connect);
connect();
