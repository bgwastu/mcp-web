const test = require("node:test");
const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const vm = require("node:vm");

const source = readFileSync("extension/content.js", "utf8");

function harness() {
  let now = 0;
  let tick = null;
  const sent = [];
  const state = { markdown: "", complete: false };

  const node = (isMain) => ({
    children: [],
    get innerHTML() { return state.markdown; },
    get textContent() { return state.markdown; },
    querySelector(selector) {
      if (selector === '[data-container-id="main-col"]') return isMain ? null : mainCol;
      if (selector === "[data-snt]") return isMain && state.complete ? {} : null;
      return null;
    },
    querySelectorAll: () => [],
    cloneNode() { return node(isMain); },
  });
  const mainCol = node(true);
  const container = node(false);

  const location = {
    ancestorOrigins: ["chrome-extension://test"],
    pathname: "/search",
    search: "?q=test&udm=50",
    hash: "#_oq=1",
  };
  const ctx = vm.createContext({
    window: { top: {}, location },
    location,
    chrome: {
      runtime: { id: "test", sendMessage: (message) => sent.push(message) },
    },
    document: {
      body: { get textContent() { return state.markdown; } },
      querySelector: (selector) => (selector === '[data-subtree="aimc"]' ? container : null),
    },
    URL,
    URLSearchParams,
    Date: { now: () => now },
    setInterval(fn) { tick = fn; return 1; },
    clearInterval() { tick = null; },
    MutationObserver: class { observe() {} disconnect() {} },
    TurndownService: class { addRule() {} turndown(html) { return html; } },
  });
  vm.runInContext(source, ctx);

  const advance = (ms) => {
    now += ms;
    tick?.();
  };
  return { state, sent, advance };
}

test("waits past a mid-answer pause until rating buttons appear", () => {
  const { state, sent, advance } = harness();
  state.markdown = "Short intro before searching.";
  advance(5000);
  // Stays unchanged for 20 s (well past the old 6 s limit).
  advance(20000);
  assert.equal(sent.length, 0);

  state.markdown = "Short intro before searching. Full researched answer.";
  advance(10000);
  assert.equal(sent.length, 0);

  state.complete = true;
  advance(500);
  assert.equal(sent.length, 1);
  assert.equal(sent[0].markdown, state.markdown);
});

test("without rating buttons, sends once text stays unchanged for 40 s", () => {
  const { state, sent, advance } = harness();
  state.markdown = "Complete answer without rating buttons.";
  advance(500);
  advance(39500);
  assert.equal(sent.length, 0);
  advance(500);
  assert.equal(sent.length, 1);
  assert.equal(sent[0].markdown, state.markdown);
});

test("gives up at MAX_WAIT if unfinished text keeps changing", () => {
  const { state, sent, advance } = harness();
  state.markdown = "First part of the answer.";
  advance(500);
  advance(35000);
  state.markdown = "Second part of the answer.";
  advance(500);
  advance(39000);
  assert.equal(sent.length, 1);
  assert.equal(sent[0].error, "no_answer");
});
