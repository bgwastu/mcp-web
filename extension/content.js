// Reads the Google AI Mode answer inside the hidden frames this extension opens.
// The extraction code is adapted from google-ai-mode-mcp (MIT, see LICENSE-google-ai-mode-mcp).
(() => {
  // Only frames of this extension's offscreen page: never the user's own tabs.
  if (window.top === window) return;
  if (location.ancestorOrigins?.[0] !== `chrome-extension://${chrome.runtime.id}`) return;

  const key = new URLSearchParams(location.hash.slice(1)).get("_oq") || /^mcp-(\d+)$/.exec(window.name)?.[1];
  const send = (result) => chrome.runtime.sendMessage({ type: "ANSWER", key, ...result });

  // Google sends suspected bots to /sorry/. The page is passed on so the person can solve it.
  if (location.pathname.startsWith("/sorry")) {
    send({ error: "captcha", url: location.href });
    return;
  }
  if (!key || new URLSearchParams(location.search).get("udm") !== "50") return;

  // A thorough answer can take a while. Shorter than the extension's own limit and the
  // server's 90 s, so that the server hears why there is no answer.
  const MAX_WAIT = 75000;
  const POLL = 500;
  // Without Google's "finished" sign, how long the text must stay unchanged.
  // AI Mode can pause for 15+ seconds after its intro while researching.
  const STABLE = 40000;
  const QUOTA = [
    /\byou(?:['`’]ve| have)\s+reached\s+(?:your\s+)?(?:daily\s+)?(?:usage\s+)?limit\b/i,
    /\b(?:daily\s+)?(?:usage\s+)?limit\s+(?:has\s+been\s+)?reached\b/i,
  ];

  function findAIOverviewContainer() {
    // Strategy 1: data attributes
    const byAttr =
      document.querySelector('[data-subtree="aimc"]') ||
      document.querySelector('[data-attrid="ai_overview"]');
    if (byAttr) return byAttr;

    // Strategy 2: heading text walk-up
    const headings = document.querySelectorAll("h2, h3, [role='heading']");
    for (const h of headings) {
      if (/ai overview/i.test(h.textContent)) {
        // Walk up to find a content-rich ancestor
        let node = h.parentElement;
        for (let i = 0; i < 5 && node; i++) {
          if (node.querySelectorAll("p, li, span").length >= 3) return node;
          node = node.parentElement;
        }
        // Fallback: return direct parent
        return h.parentElement;
      }
    }

    // Strategy 3: TreeWalker text scan
    const walker = document.createTreeWalker(
      document.body,
      NodeFilter.SHOW_TEXT,
      {
        acceptNode: (n) =>
          /ai overview/i.test(n.textContent)
            ? NodeFilter.FILTER_ACCEPT
            : NodeFilter.FILTER_REJECT,
      }
    );
    const textNode = walker.nextNode();
    if (textNode) {
      let node = textNode.parentElement;
      for (let i = 0; i < 8 && node; i++) {
        if (node.querySelectorAll("p, li, span").length >= 3) return node;
        node = node.parentElement;
      }
    }

    return null;
  }

  function createTurndownService() {
    const td = new TurndownService({
      headingStyle: "atx",
      bulletListMarker: "-",
      codeBlockStyle: "fenced",
    });

    // Custom rule: convert [role="heading"] divs/spans to markdown headings
    td.addRule("roleHeadings", {
      filter: (node) =>
        node.getAttribute && node.getAttribute("role") === "heading",
      replacement: (content) => {
        const text = content.trim();
        if (!text) return "";
        return `\n\n### ${text}\n\n`;
      },
    });

    // Turndown has no tables of its own, and comparisons are often tables.
    td.addRule("tables", {
      filter: "table",
      replacement: (_, table) => {
        const rows = [...table.querySelectorAll("tr")].map((row) =>
          [...row.children].map((cell) => cell.textContent.replace(/\s+/g, " ").trim().replace(/\|/g, "\\|"))
        );
        if (!rows.length) return "";
        const line = (cells) => `| ${cells.join(" | ")} |`;
        const divider = rows[0].map(() => "---");
        return `\n\n${[rows[0], divider, ...rows.slice(1)].map(line).join("\n")}\n\n`;
      },
    });

    // Custom rule: skip base64/data images
    td.addRule("skipDataImages", {
      filter: (node) =>
        node.nodeName === "IMG" &&
        (node.getAttribute("src") || "").startsWith("data:"),
      replacement: () => "",
    });

    // Custom rule: clean Google redirect links
    td.addRule("googleLinks", {
      filter: (node) => node.nodeName === "A" && node.getAttribute("href"),
      replacement: (content, node) => {
        let href = node.getAttribute("href") || "";
        // Unwrap Google redirect
        if (href.startsWith("/url?")) {
          try {
            const u = new URL(href, "https://www.google.com");
            href = u.searchParams.get("q") || u.searchParams.get("url") || href;
          } catch {
            // keep as-is
          }
        }
        // Skip internal Google links with no useful href
        if (href.startsWith("/search") || href.startsWith("#")) {
          return content;
        }
        return `[${content}](${href})`;
      },
    });

    return td;
  }

  function extractCitations(container) {
    const links = container.querySelectorAll("a[href]");
    const seen = new Set();
    const citations = [];

    for (const a of links) {
      let href = a.getAttribute("href");
      if (!href) continue;
      // Unwrap Google redirect
      if (href.startsWith("/url?")) {
        try {
          const u = new URL(href, "https://www.google.com");
          href = u.searchParams.get("q") || u.searchParams.get("url") || href;
        } catch {
          continue;
        }
      }
      // Filter out internal/junk links
      if (
        !href ||
        href.startsWith("/") ||
        href.startsWith("#") ||
        href.includes("google.com/search") ||
        href.includes("accounts.google.com") ||
        href.includes("policies.google.com") ||
        href.includes("support.google.com") ||
        href.startsWith("data:") ||
        href.length < 10
      ) {
        continue;
      }
      // Strip Google text fragments for cleaner URLs
      const clean = href.replace(/#:~:text=.*$/, "");
      if (!seen.has(clean)) {
        seen.add(clean);
        citations.push(clean);
      }
    }

    return citations;
  }

  function stripNonContentElements(root) {
    root
      .querySelectorAll(
        'style, script, noscript, template, link[rel="stylesheet"]'
      )
      .forEach((el) => el.remove());
  }

  // Google renders the rating buttons (data-snt) under an answer only once it
  // has finished streaming, in every UI language.
  function isAnswerComplete(mainCol) {
    return Boolean(mainCol?.querySelector("[data-snt]"));
  }

  // Google draws formulas as an aria-hidden SVG of positioned glyphs: a raised
  // glyph (negative translate y) is a superscript, a lowered one a subscript.
  function mathSvgToText(svg) {
    let out = "";
    let level = 0;
    let run = "";
    const flush = () => {
      if (!run) return;
      if (level === 0) out += run;
      else if (level < 0 && /^[∘°]$/.test(run.normalize("NFKC"))) out += "°";
      else out += (level < 0 ? "^" : "_") + (/^[\p{L}\p{N}]+$/u.test(run.normalize("NFKC")) ? run : `(${run})`);
      run = "";
    };
    for (const glyph of svg.querySelectorAll("text")) {
      const shift = /translate\(\s*[-\d.]+\s*,\s*([-\d.]+)/.exec(glyph.getAttribute("transform") || "");
      const y = shift ? parseFloat(shift[1]) : 0;
      const glyphLevel = y < -0.1 ? -1 : y > 0.1 ? 1 : 0;
      if (glyphLevel !== level) {
        flush();
        level = glyphLevel;
      }
      run += glyph.textContent;
    }
    flush();
    return out.normalize("NFKC").replace(/∘(?=[_^(]*[CFK])/g, "°");
  }

  function mathHolderText(holder) {
    const svg = holder.querySelector("svg");
    if (svg && svg.querySelector("text")) return mathSvgToText(svg);
    const math = holder.querySelector("math");
    if (!math) return "";
    const copy = math.cloneNode(true);
    copy.querySelectorAll("annotation, annotation-xml").forEach((el) => el.remove());
    return copy.textContent.normalize("NFKC");
  }

  // The footer of an answer holds the rating buttons, the legal links and the
  // AI disclaimer. Answer text may cite Google's own help pages, so only the
  // rating buttons mark the footer; it is recognised on the live tree, before
  // hidden elements are dropped.
  function isAnswerFooter(el) {
    return Boolean(el.querySelector("[data-snt]"));
  }

  // The answer DOM carries hidden UI text (copy toasts, share dialog, feedback
  // form); computed style is only available on the live tree, so hidden
  // elements and the footer are tagged there and dropped from the clone.
  function cloneVisible(root) {
    // A formula can be split into nested holders; only the innermost ones carry
    // the drawing, outer ones are plain layout.
    const holders = [...root.querySelectorAll("[data-xpm-math-type]")].filter(
      (holder) => !holder.querySelector("[data-xpm-math-type]")
    );
    holders.forEach((holder, i) => holder.setAttribute("data-gas-math", String(i)));
    const mathTexts = holders.map(mathHolderText);

    const hidden = [];
    // Google wraps names and links inside a sentence in divs laid out as inline, or as
    // `display: contents` so that their children join the line around them. Turndown
    // treats every div as a block and would put each link on a line of its own, so these
    // become spans in the clone.
    const inlineDivs = [];
    // Whether the element flows in its parent's line (true), breaks it like a block
    // (false) or is not shown (null). A `contents` element has no box of its own, so it
    // is only as inline as what it holds.
    const visit = (el) => {
      if (el.hasAttribute("data-gas-math")) return getComputedStyle(el).display.startsWith("inline");
      const style = getComputedStyle(el);
      if (
        style.display === "none" ||
        style.visibility === "hidden" ||
        el.getAttribute("aria-hidden") === "true"
      ) {
        hidden.push(el);
        return null;
      }
      const inside = [...el.children].map(visit);
      const inline =
        style.display.startsWith("inline") ||
        (style.display === "contents" && inside.every((flow) => flow !== false));
      if (el.tagName === "DIV" && inline) inlineDivs.push(el);
      return inline;
    };
    for (const child of root.children) visit(child);
    const wrapper =
      root.querySelector('[data-container-id="main-col"]')?.children[0] || root.children[0];
    hidden.push(...[...(wrapper?.children || [])].filter(isAnswerFooter));
    hidden.forEach((el) => el.setAttribute("data-gas-hidden", ""));
    inlineDivs.forEach((el) => el.setAttribute("data-gas-inline", ""));
    const clone = root.cloneNode(true);
    hidden.forEach((el) => el.removeAttribute("data-gas-hidden"));
    inlineDivs.forEach((el) => el.removeAttribute("data-gas-inline"));
    holders.forEach((holder) => holder.removeAttribute("data-gas-math"));
    clone.querySelectorAll("[data-gas-hidden]").forEach((el) => el.remove());
    clone.querySelectorAll("[data-gas-inline]").forEach((div) => {
      const span = document.createElement("span");
      span.append(...div.childNodes);
      div.replaceWith(span);
    });
    // Entity names in the answer are clickable chips (span role=button); keep
    // their text before the UI-button cleanup removes every role=button.
    clone.querySelectorAll('span[role="button"]').forEach((chip) => {
      chip.replaceWith(document.createTextNode(chip.textContent));
    });
    clone.querySelectorAll("[data-gas-math]").forEach((holder) => {
      const replacement = document.createElement("span");
      replacement.textContent = mathTexts[Number(holder.getAttribute("data-gas-math"))];
      holder.replaceWith(replacement);
    });
    return clone;
  }

  // A code block is a header row (language label, then the pre) followed by a
  // row with the copy button and a "use code with caution" caption.
  function convertCodeBlocks(root) {
    for (const pre of root.querySelectorAll("pre")) {
      const header = pre.parentElement?.parentElement;
      const isCodeHeader = header?.children.length === 2;
      const label = isCodeHeader ? [...header.children].find((child) => !child.contains(pre)) : null;
      const language = (label?.textContent || "").trim();
      const code = document.createElement("code");
      if (/^[\w#+.-]{1,20}$/.test(language)) {
        code.className = `language-${language.toLowerCase()}`;
        label.remove();
      }
      code.textContent = pre.textContent;
      pre.replaceChildren(code);
      const caption = isCodeHeader ? header.nextElementSibling : null;
      if (
        caption &&
        caption.querySelector("button") &&
        !caption.querySelector("pre") &&
        caption.textContent.trim().length < 120
      ) {
        caption.remove();
      }
    }
  }

  function echoKey(text) {
    return (text || "").toLowerCase().replace(/\s+/g, " ").replace(/[\s?!.¿¡]+$/u, "").trim();
  }

  // Turns a cloneVisible() copy of an answer into markdown. A heading that only
  // repeats the question is dropped; every other heading is a real section.
  function answerMarkdown(clone, question) {
    stripNonContentElements(clone);
    convertCodeBlocks(clone);
    clone
      .querySelectorAll('[data-dtype], button, [role="button"], svg, [data-subtree="aimba"]')
      .forEach((el) => el.remove());

    // Source card clusters: many links and images among the wrapper's children
    const wrapper =
      clone.querySelector('[data-container-id="main-col"]')?.children[0] || clone.children[0] || clone;
    for (const child of [...wrapper.children]) {
      if (child.querySelectorAll("a").length > 3 && child.querySelectorAll("img").length > 3) {
        child.remove();
      }
    }
    clone.querySelectorAll('img[src^="data:"]').forEach((el) => el.remove());

    const firstHeading = clone.querySelector('h2, h3, [role="heading"]');
    if (firstHeading && question && echoKey(firstHeading.textContent) === echoKey(question)) {
      firstHeading.remove();
    }

    // Adjacent bold runs come out as "**a****b**"
    return createTurndownService().turndown(clone.innerHTML).replace(/\*{4}/g, "").trim();
  }

  function extractContent(container) {
    // Use main-col for markdown (AI response only), fall back to full container
    const mainCol = container.querySelector('[data-container-id="main-col"]');
    const question = new URLSearchParams(window.location.search).get("q") || "";
    const markdown = answerMarkdown(cloneVisible(mainCol || container), question);
    const citations = extractCitations(container);

    return { markdown, citations, complete: isAnswerComplete(mainCol) };
  }

  function hasMeaningfulMarkdown(markdown) {
    const text = markdown
      .replace(/[`*_#[\]()>-]+/g, " ")
      .replace(/\s+/g, " ")
      .trim();

    if (!text) return false;

    const lower = text.toLowerCase();
    if (
      lower === "loading" ||
      lower === "generating" ||
      lower === "searching" ||
      lower === "thinking"
    ) {
      return false;
    }

    const alnumLength = text.replace(/[^\p{L}\p{N}]/gu, "").length;
    return alnumLength >= 7;
  }


  let finished = false;
  let signature = "";
  let changed = Date.now();
  const started = Date.now();

  function finish(result) {
    finished = true;
    observer.disconnect();
    clearInterval(timer);
    send(result);
  }

  function attempt() {
    if (finished) return;
    try {
      const container = findAIOverviewContainer();
      const { markdown, citations, complete } = container
        ? extractContent(container)
        : { markdown: "", citations: [], complete: false };
      const usable = hasMeaningfulMarkdown(markdown);
      // An answer may itself talk about usage limits, so only an unfinished page is checked.
      const text = (container || document.body).textContent || "";
      if (!complete && text.length < 2000 && QUOTA.some((pattern) => pattern.test(text))) {
        return finish({ error: "quota" });
      }
      if (markdown !== signature) {
        signature = markdown;
        changed = Date.now();
      }
      // A heading with nothing under it means the rest has not arrived.
      const cut = /(^|\n)#{1,6} [^\n]*$/.test(markdown);
      if (usable && !cut && (complete || Date.now() - changed >= STABLE)) {
        return finish({ markdown, citations });
      }
      // A half-written answer is not sent: it would be cached as if it were whole.
      if (Date.now() - started >= MAX_WAIT) finish({ error: "no_answer" });
    } catch (error) {
      finish({ error: `extraction: ${error.message}` });
    }
  }

  const observer = new MutationObserver(attempt);
  observer.observe(document.body, { childList: true, subtree: true, characterData: true });
  const timer = setInterval(attempt, POLL);
  attempt();
})();
