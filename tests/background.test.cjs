const test = require("node:test");
const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const vm = require("node:vm");

function worker() {
  const sent = [], cleared = [], saved = [];
  let receive;
  const event = { addListener() {} };
  const noop = async () => {};
  const chrome = {
    runtime: {
      id: "test", onStartup: event, onInstalled: event, sendMessage: noop,
      onMessage: { addListener(fn) { receive = fn; } },
    },
    tabs: { onUpdated: event, onRemoved: event },
    alarms: { onAlarm: event, get: async () => true },
    action: { setBadgeText: noop, setBadgeBackgroundColor: noop },
    storage: {
      local: { get: async () => ({}) },
      session: { set: async data => saved.push(data), remove: async keys => cleared.push(keys) },
    },
  };
  const ctx = vm.createContext({
    chrome, URL, WebSocket: { OPEN: 1 }, clearTimeout, importScripts() {},
    transport: { readyState: 1, send: data => sent.push(JSON.parse(data)) },
  });
  vm.runInContext(readFileSync("extension/background.js", "utf8"), ctx);
  vm.runInContext("socket = transport; googleJob = 1; jobs.set(1, 0); jobs.set(2, 0)", ctx);
  const answer = data => receive({ type: "ANSWER", ...data }, { id: "test" });
  return { sent, saved, cleared, answer };
}

const captcha = { error: "captcha", url: "https://www.google.com/sorry/" };

test("a CAPTCHA without a job number leaves Reddit running", () => {
  const { sent, saved, cleared, answer } = worker();
  answer(captcha);
  assert.deepEqual(sent.map(r => r.job), [1]);
  assert.equal(saved[0].captcha, captcha.url);
  answer({ key: "2", markdown: "thread" });
  assert.equal(sent[1].markdown, "thread");
  assert.equal(cleared.length, 0);
});

test("only an active Google answer clears the prompt", () => {
  const { sent, saved, cleared, answer } = worker();
  answer({ key: "2", ...captcha });
  answer({ key: "99", markdown: "stale" });
  assert.equal(sent.length, 0);
  assert.equal(saved.length, 0);
  assert.equal(cleared.length, 0);
  answer({ key: "1", markdown: "answer" });
  assert.equal(cleared.length, 1);
  answer(captcha);
  assert.equal(sent.length, 1);
});
