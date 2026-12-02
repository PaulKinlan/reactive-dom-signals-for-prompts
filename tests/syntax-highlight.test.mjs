import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import {
  detectLanguage,
  highlightElement,
  tokenizeCode,
} from "../public/lib/syntax-highlight.js";

const here = path.dirname(fileURLToPath(import.meta.url));
const root = path.resolve(here, "..");

describe("CSP-safe syntax highlighter and DOM hygiene", () => {
  it("tokenizes JS + HTML setup snippets losslessly without misreading comparisons as tags", () => {
    const sample = [
      "<!-- 1. Page HTML Setup (public/index.html) -->",
      '<div id="topic-surface" contenteditable="true">Prompt text</div>',
      "// Comparison must stay plain",
      "const active = count < maxNodes && delay >= 90;",
      'const res = await fetch("/api/stream-step", { method: "POST", signal });',
    ].join("\n");

    assert.equal(detectLanguage(sample), "js");
    const tokens = tokenizeCode(sample, "js");
    assert.equal(tokens.map((t) => t.value).join(""), sample);

    const types = new Set(tokens.map((t) => t.type));
    assert.ok(types.has("cm"));
    assert.ok(types.has("tag"));
    assert.ok(types.has("attr"));
    assert.ok(types.has("str"));
    assert.ok(types.has("kw"));
    assert.ok(types.has("num"));
    assert.ok(types.has("fn"));

    const maxNodesToken = tokens.find((t) => t.value.includes("maxNodes"));
    assert.equal(maxNodesToken?.type, "plain");
  });

  it("tokenizes DAG plan and cache JSON losslessly with status accents", () => {
    const sample = JSON.stringify(
      {
        generation: 3,
        action: "reuse-sibling",
        status: "aborted",
        cached: true,
        depHash: "a1b2c3d4",
      },
      null,
      2
    );

    assert.equal(detectLanguage(sample), "json");
    const tokens = tokenizeCode(sample, "json");
    assert.equal(tokens.map((t) => t.value).join(""), sample);

    assert.ok(tokens.some((t) => t.type === "key" && t.value === '"generation"'));
    assert.ok(tokens.some((t) => t.type === "num" && t.value === "3"));
    assert.ok(tokens.some((t) => t.type === "ok" && t.value === '"reuse-sibling"'));
    assert.ok(tokens.some((t) => t.type === "deny" && t.value === '"aborted"'));
    assert.ok(tokens.some((t) => t.type === "kw" && t.value === "true"));
    assert.ok(tokens.some((t) => t.type === "str" && t.value === '"a1b2c3d4"'));
  });

  it("highlights an element in place using DocumentFragment and span nodes only", () => {
    const appended = [];
    const mockDoc = {
      createDocumentFragment() {
        const children = [];
        return {
          children,
          appendChild(node) {
            children.push(node);
            return node;
          },
        };
      },
      createTextNode(data) {
        return { kind: "text", data };
      },
      createElement(tag) {
        return { kind: "element", tag, className: "", textContent: "" };
      },
    };
    const codeEl = {
      textContent: 'const x = 42;',
      dataset: { lang: "js" },
      ownerDocument: mockDoc,
      replaceChildren(frag) {
        appended.push(...frag.children);
      },
    };

    highlightElement(codeEl);
    assert.equal(codeEl.dataset.highlighted, "true");
    assert.ok(appended.some((n) => n.kind === "element" && n.className === "hl-kw" && n.textContent === "const"));
    assert.ok(appended.some((n) => n.kind === "element" && n.className === "hl-num" && n.textContent === "42"));
  });

  it("keeps client JS and HTML free of unsafe HTML/script sinks", () => {
    const jsFiles = [
      "public/app.js",
      "public/lib/signal-dag.js",
      "public/lib/syntax-highlight.js",
    ];
    const unsafeSinkRe =
      /\b(innerHTML|outerHTML|insertAdjacentHTML|setHTMLUnsafe|createContextualFragment|document\.write|eval)\b|\bnew\s+Function\b|\bsrcdoc\b/;

    for (const relPath of jsFiles) {
      const src = fs.readFileSync(path.join(root, relPath), "utf8");
      const codeOnly = src
        .replace(/\/\*[\s\S]*?\*\//g, "")
        .replace(/\/\/[^\n]*/g, "");
      assert.equal(unsafeSinkRe.test(codeOnly), false, `Unsafe sink detected in ${relPath}`);
    }

    const htmlSrc = fs.readFileSync(path.join(root, "public/index.html"), "utf8");
    const inlineScriptRe = /<script(?![^>]*\bsrc=)[^>]*>/i;
    const inlineHandlerRe = /\son[a-z]+\s*=/i;
    assert.equal(inlineScriptRe.test(htmlSrc), false, "Inline <script> detected in public/index.html");
    assert.equal(inlineHandlerRe.test(htmlSrc), false, "Inline on*= handler detected in public/index.html");
    assert.equal(/\bsrcdoc\s*=/i.test(htmlSrc), false, "srcdoc attribute detected in public/index.html");
  });

  it("enforces responsive @container diagram, valid accessibility, dark mode, embed bridge, and safe links", () => {
    const htmlSrc = fs.readFileSync(path.join(root, "public/index.html"), "utf8");
    const cssSrc = fs.readFileSync(path.join(root, "public/styles.css"), "utf8");
    const appSrc = fs.readFileSync(path.join(root, "public/app.js"), "utf8");

    // Zero <text> inside any <svg>
    const svgBlocks = htmlSrc.match(/<svg[\s\S]*?<\/svg>/gi) ?? [];
    for (const svg of svgBlocks) {
      assert.equal(/<text\b/i.test(svg), false, "Found <text> inside <svg> in public/index.html");
    }

    // No invalid <label for="topic-surface"> targeting a contenteditable div
    assert.equal(/<label[^>]*\bfor=["']topic-surface["']/i.test(htmlSrc), false);

    // No stale "5-node" copy
    assert.equal(/5-node|five-node/i.test(htmlSrc), false);

    // Consolidation banner links to reactive-prompt-cells
    assert.match(htmlSrc, /reactive-prompt-cells\.kinlan-test\.workers\.dev/);

    // Every target="_blank" link has rel="noopener noreferrer"
    const blankLinks = htmlSrc.match(/<a\b[^>]*\btarget=["']_blank["'][^>]*>/gi) ?? [];
    assert.ok(blankLinks.length > 0);
    for (const tag of blankLinks) {
      assert.match(tag, /\brel=["']noopener noreferrer["']/i, `Missing rel="noopener noreferrer" on ${tag}`);
    }

    // CSS has @container arch-diagram, embed mode, and dark mode tokens
    assert.match(cssSrc, /container:\s*arch-diagram\s*\/\s*inline-size/);
    assert.match(cssSrc, /@container\s+arch-diagram/);
    assert.match(cssSrc, /:root\[data-embed="1"\]/);
    assert.match(cssSrc, /color-scheme:\s*light dark/);
    assert.match(cssSrc, /light-dark\(/);
    assert.match(cssSrc, /@media\s*\(prefers-color-scheme:\s*dark\)/);
    assert.match(cssSrc, /#1c1a17/i);

    // app.js implements embed mode + ResizeObserver height postMessage bridge
    assert.match(appSrc, /dataset\.embed\s*=\s*"1"/);
    assert.match(appSrc, /aifocus:lab-height/);
    assert.match(appSrc, /ResizeObserver/);
  });
});
