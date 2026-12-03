#!/usr/bin/env node
/**
 * Small CLI for a Plane instance.
 * JavaScript port of plane_cli.py: same commands, options and output.
 *
 * Node 18+ only, no dependencies (built-in fetch, util.parseArgs).
 * Auth: pass --api-key or --api-key-file, set PLANE_API_KEY, or save the key in
 * ~/.config/plane/api_key (override the path with PLANE_API_KEY_FILE).
 * Instance: pass --url and --workspace, or set PLANE_URL (for example
 * https://plane.example.com) and PLANE_WORKSPACE (the workspace slug).
 *
 * Read-only unless --write is given: create, update, comment, link and page
 * refuse to run without it (--dry-run needs none).
 *
 * Examples:
 *   plane_cli.mjs me
 *   plane_cli.mjs items ABC --assignee me
 *   plane_cli.mjs --write create ABC --from-ticket ticket.md --assignee me --priority high
 *   plane_cli.mjs export --assignee me --open --out mine.json
 *   plane_cli.mjs update ABC-123 --state Done --write
 *   plane_cli.mjs show https://plane.example.com/team/browse/ABC-123/   (a ticket link works anywhere a key does)
 *   plane_cli.mjs comment ABC-123 --file - --write < note.md
 *   plane_cli.mjs page ABC "Release notes" --file notes.md --write
 *   plane_cli.mjs page ABC "Scratch" --file - --write < note.md
 *   plane_cli.mjs pages ABC
 *   plane_cli.mjs pages ABC "Release notes"
 *   plane_cli.mjs pages ABC "Old draft" --delete --write
 *   plane_cli.mjs pages ABC "Draft" --archive --write
 *   plane_cli.mjs pages ABC "Team notes" --private --write
 */

import { readFile, writeFile } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";
import { parseArgs } from "node:util";

const PRIORITIES = ["urgent", "high", "medium", "low", "none"];
const FORMATS = ["auto", "text", "markdown", "html"];
// Plane state groups that mean the work is finished.
const CLOSED_STATE_GROUPS = new Set(["completed", "cancelled"]);
// Statuses worth retrying. 429 means Plane refused the request before doing
// anything, so it is the only one safe to retry for writes (POST/PATCH):
// after a 5xx or a dropped connection the write may already have happened.
const RETRY_STATUSES = new Set([429, 502, 503, 504]);
const SAFE_METHODS = new Set(["GET", "HEAD"]);
// Commands that change Plane data. They run only with --write (or --dry-run).
const WRITE_COMMANDS = new Set(["create", "update", "comment", "link", "page"]);
const NO_KEY_MESSAGE =
  "No API key. Pass --api-key, set PLANE_API_KEY, or save it in " +
  "~/.config/plane/api_key (create one in Plane: Profile settings > API tokens).";

class PlaneError extends Error {
  constructor(message, status = null) {
    super(message);
    this.name = "PlaneError";
    this.status = status; // HTTP status code, when the error came from the API
  }
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/** Caps how many async jobs run at once (Plane allows 60 requests/minute per key). */
class Limiter {
  constructor(size) {
    this.size = size;
    this.active = 0;
    this.waiting = [];
  }

  async run(job) {
    while (this.active >= this.size) await new Promise((resolve) => this.waiting.push(resolve));
    this.active++;
    try {
      return await job();
    } finally {
      this.active--;
      this.waiting.shift()?.();
    }
  }
}

// --- Plane API client ------------------------------------------------------

class PlaneClient {
  // Fields a listing needs; asking only for these keeps 1000-item pages fast.
  static LIST_FIELDS =
    "id,sequence_id,name,state,priority,assignees,labels,created_at,updated_at,start_date,target_date";

  constructor({ baseUrl, workspace, apiKey, concurrency = 8, retries = 4, timeoutMs = 60_000, allowWrites = false }) {
    if (!baseUrl.startsWith("https://")) throw new PlaneError(`Plane URL must be https, got ${baseUrl}`);
    this.baseUrl = baseUrl.replace(/\/+$/, "");
    this.apiRoot = `${this.baseUrl}/api/v1`;
    this.workspace = workspace;
    this.apiKey = apiKey;
    this.limiter = new Limiter(concurrency);
    this.retries = retries;
    this.timeoutMs = timeoutMs;
    this.allowWrites = allowWrites;
  }

  async request(method, path, { params, body } = {}) {
    // Checked here, not in the constructor, so --dry-run works without a key.
    if (!this.apiKey) throw new PlaneError(NO_KEY_MESSAGE);
    // Second line of defence behind the command check in main(): no write
    // leaves this client unless --write was given.
    if (!SAFE_METHODS.has(method) && !this.allowWrites) {
      throw new PlaneError(`Refusing ${method} ${path}: write operations need --write.`);
    }
    const url = new URL(`${this.apiRoot}/${path.replace(/^\/+/, "")}`);
    for (const [key, value] of Object.entries(params ?? {})) {
      if (value !== null && value !== undefined) url.searchParams.set(key, String(value));
    }
    const target = url.pathname + url.search;
    const headers = {
      "X-Api-Key": this.apiKey,
      Accept: "application/json",
      // Some Cloudflare deployments reject default library agents (error 1010).
      "User-Agent": "plane-cli/1.0",
    };
    const payload = body === undefined ? undefined : JSON.stringify(body);
    if (payload !== undefined) headers["Content-Type"] = "application/json";
    const safe = SAFE_METHODS.has(method);

    for (let attempt = 0; attempt <= this.retries; attempt++) {
      const lastTry = attempt === this.retries;
      let response, text;
      try {
        [response, text] = await this.limiter.run(async () => {
          const res = await fetch(url, { method, headers, body: payload, signal: AbortSignal.timeout(this.timeoutMs) });
          return [res, await res.text()];
        });
      } catch (err) {
        if (!safe || lastTry) throw new PlaneError(`${method} ${target} failed: ${err.cause?.message ?? err.message}`);
        await sleep(2 ** attempt * 1000);
        continue;
      }
      const retryable = response.status === 429 || (safe && RETRY_STATUSES.has(response.status));
      if (retryable && !lastTry) {
        // Wait outside the limiter so other requests can go ahead.
        await sleep((Number(response.headers.get("retry-after")) || 2 ** attempt) * 1000);
        continue;
      }
      if (response.status >= 400) {
        const hint = response.status === 429 ? " (rate limit: 60 requests/minute per key)" : "";
        throw new PlaneError(`${method} ${target} -> HTTP ${response.status}${hint}: ${text.slice(0, 500)}`, response.status);
      }
      return text ? JSON.parse(text) : null;
    }
    throw new Error("unreachable");
  }

  ws(path) {
    return `workspaces/${this.workspace}/${path.replace(/^\/+/, "")}`;
  }

  itemPath(item, suffix = "") {
    return this.ws(`projects/${item.project}/work-items/${item.id}/${suffix}`);
  }

  browseUrl(key) {
    return `${this.baseUrl}/${this.workspace}/browse/${key.toUpperCase()}/`;
  }

  pageUrl(projectId, pageId) {
    return `${this.baseUrl}/${this.workspace}/projects/${projectId}/pages/${pageId}`;
  }

  /**
   * Every result of a paginated listing. Page 0 gives total_pages; the rest
   * are fetched at once by page number (cursor "per_page:page:0").
   */
  async allPages(path, params = {}) {
    params = { per_page: 1000, ...params };
    const first = await this.request("GET", path, { params });
    if (Array.isArray(first)) return first; // some endpoints are not paginated
    const pages = first.total_pages || 1;
    const rest = await Promise.all(
      Array.from({ length: pages - 1 }, (_, i) =>
        this.request("GET", path, { params: { ...params, cursor: `${params.per_page}:${i + 1}:0` } }),
      ),
    );
    const results = [...(first.results ?? []), ...rest.flatMap((page) => page.results ?? [])];
    // Offset pages can overlap or skip if items change mid-fetch: drop
    // repeats, and say so when the count no longer matches the total.
    const unique = results.length && "id" in results[0] ? [...new Map(results.map((r) => [r.id, r])).values()] : results;
    if (first.total_count != null && unique.length !== first.total_count) {
      console.error(`warning: ${path} returned ${unique.length} of ${first.total_count} items; re-run if it matters`);
    }
    return unique;
  }

  // --- lookups ---------------------------------------------------------

  me() {
    return this.request("GET", "users/me/");
  }

  projects() {
    return this.allPages(this.ws("projects/"));
  }

  /** Find a project by its short identifier (e.g. ABC) or its UUID. */
  async project(identifierOrId) {
    const key = identifierOrId.toUpperCase();
    const found = (await this.projects()).find((p) => p.identifier.toUpperCase() === key || p.id === identifierOrId);
    if (!found) throw new PlaneError(`No project '${identifierOrId}' in workspace '${this.workspace}'.`);
    return found;
  }

  states(projectId) {
    return this.allPages(this.ws(`projects/${projectId}/states/`));
  }

  async stateId(projectId, name) {
    const states = await this.states(projectId);
    const found = states.find((s) => s.name.toLowerCase() === name.toLowerCase());
    if (!found) throw new PlaneError(`No state '${name}'. Choose one of: ${states.map((s) => s.name).join(", ")}`);
    return found.id;
  }

  members() {
    return this.request("GET", this.ws("members/"));
  }

  /** Resolve 'me', emails, display names or UUIDs to member ids. */
  async memberIds(names) {
    const wantsMe = names.some((n) => n.toLowerCase() === "me");
    const [members, me] = await Promise.all([this.members(), wantsMe ? this.me() : null]);
    return names.map((name) => {
      if (name.toLowerCase() === "me") return me.id;
      const wanted = name.toLowerCase();
      const matches = members.filter(
        (m) => (m.email ?? "").toLowerCase() === wanted || (m.display_name ?? "").toLowerCase() === wanted || m.id === wanted,
      );
      if (matches.length !== 1) throw new PlaneError(`No single member matches '${name}'. Run 'members' to see the list.`);
      return matches[0].id;
    });
  }

  labels(projectId) {
    return this.allPages(this.ws(`projects/${projectId}/labels/`));
  }

  async labelIds(projectId, names) {
    const byName = new Map((await this.labels(projectId)).map((l) => [l.name.toLowerCase(), l.id]));
    const missing = names.filter((n) => !byName.has(n.toLowerCase()));
    if (missing.length) {
      throw new PlaneError(`Unknown label(s): ${missing.join(", ")}. Run 'labels <project>' to see the list.`);
    }
    return names.map((n) => byName.get(n.toLowerCase()));
  }

  /** All work items of a project, 1000 per page (Plane's max), pages in parallel. */
  workItems(projectId, withDescription = false) {
    const fields = PlaneClient.LIST_FIELDS + (withDescription ? ",description_html" : "");
    return this.allPages(this.ws(`projects/${projectId}/work-items/`), { per_page: 1000, fields });
  }

  async search(query, limit = 20) {
    const data = await this.request("GET", this.ws("work-items/search/"), {
      params: { search: query, limit, workspace_search: "true" },
    });
    return data && !Array.isArray(data) && "issues" in data ? data.issues : data;
  }

  /**
   * Find a work item from a key (ABC-123) or a Plane web link. Returns
   * { item, key }, so messages show the readable key whichever was given.
   */
  async resolveWorkItem(ref) {
    const parsed = parseWorkItemRef(ref, this);
    if (parsed.key) {
      return { item: await this.request("GET", this.ws(`work-items/${parsed.key}/`)), key: parsed.key };
    }
    // A ticket-page link carries ids, not the key: look up the project for its identifier.
    const [item, projects] = await Promise.all([
      this.request("GET", this.ws(`projects/${parsed.projectId}/work-items/${parsed.itemId}/`)),
      this.projects(),
    ]);
    const proj = projects.find((p) => p.id === item.project);
    return { item, key: proj ? `${proj.identifier}-${item.sequence_id}` : parsed.itemId };
  }
}

const KEY_PATTERN = /^([A-Za-z0-9]+)-(\d+)$/;
const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/**
 * Turn a ticket reference into { key } or { projectId, itemId }. Accepts:
 *   ABC-123
 *   https://plane.example.com/team/browse/ABC-123/
 *   https://plane.example.com/team/projects/<project-id>/issues/<item-id>
 *   https://plane.example.com/team/projects/<project-id>/archives/issues/<item-id>
 * A link must point at the configured Plane host and workspace, so a link
 * from another Plane is never silently resolved against this one.
 */
function parseWorkItemRef(ref, { baseUrl, workspace }) {
  const keyMatch = KEY_PATTERN.exec(ref);
  if (keyMatch) return { key: `${keyMatch[1].toUpperCase()}-${keyMatch[2]}` };
  let url;
  try {
    url = new URL(ref);
  } catch {
    throw new PlaneError(`'${ref}' is not a work item key like ABC-123 or a Plane link.`);
  }
  const expected = new URL(baseUrl);
  if (url.host !== expected.host) {
    throw new PlaneError(`'${ref}' points at ${url.host}, but the configured Plane host is ${expected.host}.`);
  }
  const [slug, ...rest] = url.pathname.split("/").filter(Boolean);
  if (slug !== workspace) {
    throw new PlaneError(`'${ref}' is in workspace '${slug}', but the configured workspace is '${workspace}'.`);
  }
  if (rest[0] === "browse" && rest.length === 2 && KEY_PATTERN.test(rest[1])) {
    return { key: rest[1].toUpperCase() };
  }
  const issuePath = rest[2] === "archives" ? rest.slice(3) : rest.slice(2);
  if (
    rest[0] === "projects" &&
    UUID_PATTERN.test(rest[1] ?? "") &&
    issuePath.length === 2 &&
    issuePath[0] === "issues" &&
    UUID_PATTERN.test(issuePath[1])
  ) {
    return { projectId: rest[1], itemId: issuePath[1] };
  }
  throw new PlaneError(`'${ref}' is not a link to one work item. Use a .../browse/ABC-123/ link or a ticket page link.`);
}

/** The readable form of a ref without any request: the key when we have it. */
function displayRef(ref, client) {
  try {
    return parseWorkItemRef(ref, client).key ?? ref;
  } catch {
    return ref;
  }
}

// --- HTML helpers (mirror Python's html.escape / html.unescape) ------------

function escapeHtml(text, quote = true) {
  let out = String(text).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
  if (quote) out = out.replace(/"/g, "&quot;").replace(/'/g, "&#x27;");
  return out;
}

const NAMED_ENTITIES = { amp: "&", lt: "<", gt: ">", quot: '"', apos: "'", nbsp: " " };

function unescapeHtml(text) {
  return String(text).replace(/&(#x[0-9a-f]+|#\d+|[a-z]+);/gi, (whole, ref) => {
    if (ref[0] === "#") {
      const code = ref[1].toLowerCase() === "x" ? parseInt(ref.slice(2), 16) : parseInt(ref.slice(1), 10);
      return Number.isFinite(code) ? String.fromCodePoint(code) : whole;
    }
    return NAMED_ENTITIES[ref.toLowerCase()] ?? whole;
  });
}

/**
 * Plane HTML -> readable terminal text, shaped like the markdown it usually
 * came from: blank lines between blocks, "## " headings, "- " / "1. " list
 * items (nested lists indent by two spaces), indented code blocks and
 * `inline code`. Plane wraps every list item's text in a <p>, so paragraphs
 * inside a list only break the line instead of adding a blank one.
 */
class HtmlTextWriter {
  constructor() {
    this.lines = [];
    this.line = "";
    this.prefix = "";      // put in front of the next line that gets text
    this.continuation = ""; // prefix for later lines of the same list item
    this.lists = [];
    this.links = [];
    this.inPre = false;
  }

  text(raw) {
    if (this.inPre) {
      raw.split("\n").forEach((piece, i) => {
        if (i > 0) this.endLine(true);
        this.write(piece, true);
      });
      return;
    }
    const text = raw.replace(/\s+/g, " ");
    if (!this.line && text.trim() === "") return;
    this.write(this.line ? text : text.trimStart());
  }

  write(text, keepEmpty = false) {
    if (!this.line && (text || keepEmpty)) {
      this.line = (this.inPre ? "    " : "") + this.prefix;
      this.prefix = this.continuation;
    }
    this.line += text;
  }

  endLine(keepEmpty = false) {
    const done = this.line.trimEnd();
    if (done.trim() || (keepEmpty && this.inPre)) this.lines.push(done);
    this.line = "";
  }

  blankLine() {
    this.endLine();
    if (this.lines.length && this.lines.at(-1) !== "") this.lines.push("");
  }

  open(tag, attrs) {
    const heading = /^h([1-6])$/.exec(tag);
    if (heading) {
      this.blankLine();
      this.prefix = "#".repeat(Number(heading[1])) + " ";
    } else if (tag === "p" || tag === "div" || tag === "blockquote" || tag === "tr") {
      this.endLine();
    } else if (tag === "ul" || tag === "ol") {
      if (!this.lists.length) this.blankLine();
      else this.endLine();
      this.lists.push({ ordered: tag === "ol", count: 0 });
    } else if (tag === "li") {
      this.endLine();
      const list = this.lists.at(-1);
      const marker = list?.ordered ? `${++list.count}. ` : "- ";
      const indent = "  ".repeat(Math.max(0, this.lists.length - 1));
      this.prefix = indent + marker;
      this.continuation = indent + " ".repeat(marker.length);
    } else if (tag === "pre") {
      this.blankLine();
      this.inPre = true;
    } else if (tag === "code" && !this.inPre) {
      this.write("`");
    } else if (tag === "br") {
      this.endLine(true);
    } else if (tag === "hr") {
      this.blankLine();
      this.lines.push("---", "");
    } else if (tag === "td" || tag === "th") {
      if (this.line) this.write(" | ");
    } else if (tag === "a") {
      this.links.push(attrs.href ?? "");
    } else if (tag === "img" && attrs.alt) {
      this.write(`[image: ${attrs.alt}]`);
    }
  }

  close(tag) {
    if (/^h[1-6]$/.test(tag) || tag === "pre") {
      this.endLine();
      this.inPre = false;
      this.prefix = this.continuation;
      this.blankLine();
    } else if (tag === "p" || tag === "div" || tag === "blockquote") {
      if (this.lists.length) this.endLine();
      else this.blankLine();
    } else if (tag === "ul" || tag === "ol") {
      this.endLine();
      this.lists.pop();
      if (!this.lists.length) {
        this.prefix = this.continuation = "";
        this.blankLine();
      }
    } else if (tag === "li" || tag === "tr") {
      this.endLine();
    } else if (tag === "code" && !this.inPre) {
      this.write("`");
    } else if (tag === "a") {
      const href = this.links.pop();
      // Show the target only when the visible text doesn't already say it.
      if (href && !this.line.includes(href) && !href.startsWith("#")) this.write(` (${href})`);
    }
  }

  result() {
    this.endLine();
    while (this.lines.at(-1) === "") this.lines.pop();
    while (this.lines[0] === "") this.lines.shift();
    return this.lines.join("\n");
  }
}

const TAG_PATTERN = /^<(\/?)([a-zA-Z][a-zA-Z0-9]*)([^>]*?)\/?>$/;
const ATTR_PATTERN = /([a-zA-Z_:-]+)\s*=\s*("[^"]*"|'[^']*'|[^\s>]+)/g;

function htmlToText(html) {
  const writer = new HtmlTextWriter();
  for (const part of String(html ?? "").split(/(<[^>]*>)/)) {
    if (!part) continue;
    const tag = TAG_PATTERN.exec(part);
    if (!tag) {
      if (!part.startsWith("<")) writer.text(unescapeHtml(part));
      continue;
    }
    const name = tag[2].toLowerCase();
    if (tag[1]) {
      writer.close(name);
    } else {
      const attrs = {};
      for (const [, key, value] of tag[3].matchAll(ATTR_PATTERN)) {
        attrs[key.toLowerCase()] = unescapeHtml(value.replace(/^["']|["']$/g, ""));
      }
      writer.open(name, attrs);
    }
  }
  return writer.result();
}

// --- rich text: plain text / markdown -> HTML --------------------------------
//
// Plane's API stores descriptions and comments as HTML only, so the CLI has to
// convert. The markdown support is a deliberately small subset (what tickets
// use); anything it does not recognise is kept as escaped paragraph text.

const INLINE_CODE = /`([^`]+)`/g;
const LINK = /\[([^\]]+)\]\(([^)\s]+)\)/g;
const BOLD = /\*\*(.+?)\*\*/g;
const ITALIC = /(?<![\w*])[*_](?![\s*_])(.+?)(?<![\s*_])[*_](?![\w*])/g;
const HEADING = /^(#{1,6})\s+(.*)$/;
const BULLET = /^[-*+]\s+(.*)$/;
const NUMBERED = /^\d+[.)]\s+(.*)$/;

/** Plain text: blank lines split paragraphs, single newlines become <br>. */
function textToHtml(text) {
  return text
    .trim()
    .split(/\n\s*\n/)
    .filter((p) => p.trim())
    .map((p) => `<p>${p.split(/\r?\n/).map((line) => escapeHtml(line)).join("<br>")}</p>`)
    .join("");
}

/** Escape text, then apply inline markdown. Code spans are protected first
 * so their contents are never read as bold/italic/links. */
function inlineMarkdown(text) {
  const spans = [];
  let out = text.replace(INLINE_CODE, (_, code) => {
    spans.push(`<code>${escapeHtml(code)}</code>`);
    return `\x00${spans.length - 1}\x00`;
  });
  out = escapeHtml(out, false);
  // The text is already escaped here, so unescape the URL before escaping it
  // once more for the attribute (avoids "&amp;amp;").
  out = out.replace(LINK, (_, label, url) => `<a href="${escapeHtml(unescapeHtml(url))}">${label}</a>`);
  out = out.replace(BOLD, "<strong>$1</strong>");
  out = out.replace(ITALIC, "<em>$1</em>");
  return out.replace(/\x00(\d+)\x00/g, (_, index) => spans[Number(index)]);
}

/** Convert a markdown subset: headings, paragraphs, - and 1. lists, fenced
 * code blocks and inline code/bold/italic/links. */
function markdownToHtml(text) {
  const out = [];
  const para = [];
  const items = [];
  let listTag = null;
  const lines = text.split(/\r?\n/);

  const flushPara = () => {
    if (para.length) out.push(`<p>${para.map(inlineMarkdown).join("<br>")}</p>`);
    para.length = 0;
  };
  const flushList = () => {
    if (items.length) out.push(`<${listTag}>${items.map((i) => `<li><p>${i}</p></li>`).join("")}</${listTag}>`);
    items.length = 0;
    listTag = null;
  };

  for (let i = 0; i < lines.length; i++) {
    const stripped = lines[i].trim();
    let match;
    if (stripped.startsWith("```")) {
      flushPara();
      flushList();
      const lang = stripped.slice(3).trim();
      const code = [];
      for (i++; i < lines.length && !lines[i].trim().startsWith("```"); i++) code.push(lines[i]);
      const attr = lang ? ` class="language-${escapeHtml(lang)}"` : "";
      out.push(`<pre><code${attr}>${escapeHtml(code.join("\n"))}</code></pre>`);
    } else if (!stripped) {
      flushPara();
      flushList();
    } else if ((match = HEADING.exec(stripped))) {
      flushPara();
      flushList();
      const level = match[1].length;
      out.push(`<h${level}>${inlineMarkdown(match[2])}</h${level}>`);
    } else if ((match = BULLET.exec(stripped) ?? NUMBERED.exec(stripped))) {
      flushPara();
      const tag = BULLET.test(stripped) ? "ul" : "ol";
      if (listTag && listTag !== tag) flushList();
      listTag = tag;
      items.push(inlineMarkdown(match[1]));
    } else {
      flushList();
      para.push(stripped);
    }
  }
  flushPara();
  flushList();
  return out.join("");
}

function toHtml(text, format) {
  if (format === "html") return text;
  if (format === "markdown") return markdownToHtml(text);
  return textToHtml(text);
}

async function readStdin() {
  const chunks = [];
  for await (const chunk of process.stdin) chunks.push(chunk);
  return Buffer.concat(chunks).toString("utf8");
}

/** Read a file, or stdin when path is "-". */
async function readSource(path) {
  if (path === "-") return readStdin();
  try {
    return await readFile(path, "utf8");
  } catch (err) {
    throw new PlaneError(`Cannot read ${path}: ${err.message}`);
  }
}

function resolveFormat(format, path) {
  if (format !== "auto") return format;
  const lower = (path ?? "").toLowerCase();
  if (lower.endsWith(".md") || lower.endsWith(".markdown")) return "markdown";
  if (lower.endsWith(".html") || lower.endsWith(".htm")) return "html";
  return "text";
}

/** HTML from inline text or a file, or null when neither is given. */
async function bodyHtml(inlineText, path, format) {
  if (inlineText != null && path != null) throw new PlaneError("Pass the text inline or as a file, not both.");
  if (path != null) return toHtml(await readSource(path), resolveFormat(format, path));
  if (inlineText != null) return toHtml(inlineText, resolveFormat(format, null));
  return null;
}

const SUMMARY = /^\*\*Summary:\*\*\s*`?(.+?)`?\s*$/;

/** Split a doc-builder ticket into [title, body]. The title comes from the
 * "**Summary:** ..." line; everything else is the body. */
function parseTicket(text) {
  const lines = text.split(/\r?\n/);
  const index = lines.findIndex((line) => SUMMARY.test(line.trim()));
  if (index === -1) throw new PlaneError("No '**Summary:** <title>' line found in the ticket file.");
  const title = SUMMARY.exec(lines[index].trim())[1].trim();
  const body = [...lines.slice(0, index), ...lines.slice(index + 1)].join("\n").trim();
  return [title, body];
}

// --- duplicate check -----------------------------------------------------------

/** Lower-case, drop [Tag] prefixes and punctuation, for comparing titles. */
function normalizeTitle(title) {
  return (title.toLowerCase().replace(/\[[^\]]*\]/g, " ").match(/[a-z0-9_]+/g) ?? []).join(" ");
}

/**
 * Similarity ratio in [0, 1], the same measure as Python's
 * difflib.SequenceMatcher(None, a, b).ratio(): 2 * matched / (len(a) + len(b)),
 * where matches come from recursively taking the longest common block
 * (Ratcliff/Obershelp). Titles are short, so the simple search is fine.
 * Ties go to the block earliest in a, then earliest in b, as in difflib.
 */
function similarity(a, b) {
  if (!a.length && !b.length) return 1;
  // difflib's "autojunk": when b has 200+ characters, characters that make up
  // more than 1% of b are "popular" and never start or extend a match.
  const popular = new Set();
  if (b.length >= 200) {
    const counts = new Map();
    for (const ch of b) counts.set(ch, (counts.get(ch) ?? 0) + 1);
    const cap = Math.floor(b.length / 100) + 1;
    for (const [ch, count] of counts) if (count > cap) popular.add(ch);
  }
  const longestMatch = (aLo, aHi, bLo, bHi) => {
    let best = { i: aLo, j: bLo, size: 0 };
    let lengths = new Map();
    for (let i = aLo; i < aHi; i++) {
      const next = new Map();
      for (let j = bLo; j < bHi; j++) {
        if (a[i] !== b[j] || popular.has(b[j])) continue;
        const size = (lengths.get(j - 1) ?? 0) + 1;
        next.set(j, size);
        if (size > best.size) best = { i: i - size + 1, j: j - size + 1, size };
      }
      lengths = next;
    }
    // As difflib does: grow the match over equal neighbours on both sides,
    // popular characters included (they only can't *start* a match).
    while (best.i > aLo && best.j > bLo && a[best.i - 1] === b[best.j - 1]) {
      best = { i: best.i - 1, j: best.j - 1, size: best.size + 1 };
    }
    while (best.i + best.size < aHi && best.j + best.size < bHi && a[best.i + best.size] === b[best.j + best.size]) {
      best.size++;
    }
    return best;
  };
  const matched = (aLo, aHi, bLo, bHi) => {
    const { i, j, size } = longestMatch(aLo, aHi, bLo, bHi);
    if (!size) return 0;
    return size + matched(aLo, i, bLo, j) + matched(i + size, aHi, j + size, bHi);
  };
  return (2 * matched(0, a.length, 0, b.length)) / (a.length + b.length);
}

/** Work items whose titles look like this one, best match first. Searches on
 * the longest words (Plane's search is a substring match), all at once, then
 * scores each hit. */
async function similarItems(client, title, threshold = 0.6, limit = 5) {
  const wanted = normalizeTitle(title);
  const keywords = [...new Set(wanted.split(" ").filter(Boolean))].sort((x, y) => y.length - x.length).slice(0, 3);
  const seen = new Map();
  for (const hits of await Promise.all(keywords.map((word) => client.search(word, 50)))) {
    for (const hit of hits) {
      const key = `${hit.project__identifier ?? "?"}-${hit.sequence_id ?? "?"}`;
      const score = similarity(wanted, normalizeTitle(hit.name ?? ""));
      if (score >= threshold) seen.set(key, { key, name: hit.name ?? "", score });
    }
  }
  return [...seen.values()].sort((x, y) => y.score - x.score).slice(0, limit);
}

// --- output helpers --------------------------------------------------------------

const COLUMN_GAP = "  ";
const MIN_NAME_WIDTH = 20;

/** Cut text to width, ending with "…" when something was cut. */
function clip(text, width) {
  const chars = [...text];
  return chars.length <= width ? text : chars.slice(0, width - 1).join("") + "…";
}

/**
 * Column widths for a table. On a terminal, the "name" column shrinks (down
 * to MIN_NAME_WIDTH) so a row fits the window without wrapping; when output
 * goes to a file or pipe, nothing is cut, so grep and friends see full titles.
 */
function columnWidths(rows, columns, terminalWidth) {
  const widths = columns.map((col) => Math.max(col.length, ...rows.map((r) => [...String(r[col] ?? "")].length)));
  const flex = columns.indexOf("name");
  if (!terminalWidth || flex < 0) return widths;
  const total = widths.reduce((a, b) => a + b, 0) + COLUMN_GAP.length * (columns.length - 1);
  const overflow = total - terminalWidth;
  if (overflow > 0) widths[flex] = Math.max(MIN_NAME_WIDTH, widths[flex] - overflow);
  return widths;
}

function printTable(rows, columns) {
  if (!rows.length) {
    console.log("(none)");
    return;
  }
  const widths = columnWidths(rows, columns, process.stdout.isTTY ? process.stdout.columns : null);
  const last = columns.length - 1;
  // The last column isn't padded, so lines carry no trailing spaces.
  const format = (cells) =>
    cells.map((text, i) => (i === last ? clip(text, widths[i]) : clip(text, widths[i]).padEnd(widths[i]))).join(COLUMN_GAP);
  console.log(format(columns.map((col) => col.toUpperCase())));
  for (const row of rows) console.log(format(columns.map((col) => String(row[col] ?? ""))));
}

/** "2026-11-02T03:27:10.488637Z" -> "2026-11-02 03:27 UTC". */
function shortTime(value) {
  const match = /^(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2})/.exec(value ?? "");
  return match ? `${match[1]} ${match[2]} UTC` : value ?? "";
}

/** "label  value" lines with the values lined up. */
function printFields(fields) {
  const width = Math.max(...fields.map(([label]) => label.length));
  for (const [label, value] of fields) console.log(`${label.padEnd(width)}  ${value}`);
}

/** Print JSON when --json is given, else a table. */
function emit(opts, data, rows, columns) {
  if (opts.json || !rows) console.log(JSON.stringify(data, null, 2));
  else printTable(rows, columns);
}

function printDryRun(method, target, body) {
  console.log(`[dry-run] ${method} ${target}`);
  if (body !== undefined) console.log(JSON.stringify(body, null, 2));
}

// --- filtering and export ------------------------------------------------------

/** Keep items matching every filter given. `states` maps state id -> state
 * record (name, group). Each list filter matches if ANY of its values match. */
function filterItems(items, states, { assigneeIds, stateNames, priorities, openOnly } = {}) {
  const wantedStates = new Set((stateNames ?? []).map((s) => s.toLowerCase()));
  return items.filter((item) => {
    const state = states.get(item.state) ?? {};
    if (assigneeIds?.length && !(item.assignees ?? []).some((a) => assigneeIds.includes(a))) return false;
    if (wantedStates.size && !wantedStates.has((state.name ?? "").toLowerCase())) return false;
    if (priorities?.length && !priorities.includes(item.priority)) return false;
    if (openOnly && CLOSED_STATE_GROUPS.has(state.group)) return false;
    return true;
  });
}

/** Flatten a work item into a readable record: names instead of ids. */
function exportRecord(client, proj, item, states, members, labels) {
  const key = `${proj.identifier}-${item.sequence_id}`;
  const state = states.get(item.state) ?? {};
  const record = {
    key,
    project: proj.identifier,
    name: item.name,
    state: state.name ?? null,
    state_group: state.group ?? null,
    priority: item.priority ?? null,
    assignees: (item.assignees ?? []).map((a) => members.get(a) ?? { id: a }),
    labels: (item.labels ?? []).map((l) => labels.get(l) ?? l),
    start_date: item.start_date ?? null,
    target_date: item.target_date ?? null,
    created_at: item.created_at ?? null,
    updated_at: item.updated_at ?? null,
    url: client.browseUrl(key),
    id: item.id,
  };
  if ("description_html" in item) record.description_html = item.description_html;
  return record;
}

/** Fetch and filter one project. Returns its export records. */
async function exportProject(client, proj, opts, assigneeIds, members, explicit) {
  let states;
  try {
    // States first: it is cheap and tells us whether we can read the project.
    states = new Map((await client.states(proj.id)).map((s) => [s.id, s]));
  } catch (err) {
    // Exporting everything: a project you aren't a member of is skipped, not
    // fatal. A project you named explicitly still fails loudly.
    if (err instanceof PlaneError && err.status === 403 && !explicit) {
      console.error(`${proj.identifier}: skipped (no access)`);
      return [];
    }
    throw err;
  }
  const [labelList, items] = await Promise.all([
    client.labels(proj.id),
    client.workItems(proj.id, opts["with-description"]),
  ]);
  const labels = new Map(labelList.map((l) => [l.id, l.name]));
  const kept = filterItems(items, states, {
    assigneeIds,
    stateNames: opts.state,
    priorities: opts.priority,
    openOnly: opts.open,
  });
  console.error(`${proj.identifier}: ${kept.length} of ${items.length}`);
  return kept.map((item) => exportRecord(client, proj, item, states, members, labels));
}

// --- commands ----------------------------------------------------------------------

async function cmdMe(client, opts) {
  const me = await client.me();
  emit(opts, me, [me], ["display_name", "email", "id"]);
}

async function cmdProjects(client, opts) {
  const data = await client.projects();
  emit(opts, data, data.map((p) => ({ identifier: p.identifier, name: p.name, id: p.id })), ["identifier", "name", "id"]);
}

async function cmdStates(client, opts, [project]) {
  const data = await client.states((await client.project(project)).id);
  emit(opts, data, data.map((s) => ({ name: s.name, group: s.group, id: s.id })), ["name", "group", "id"]);
}

async function cmdLabels(client, opts, [project]) {
  const data = await client.labels((await client.project(project)).id);
  emit(opts, data, data.map((l) => ({ name: l.name, id: l.id })), ["name", "id"]);
}

async function cmdMembers(client, opts) {
  const data = await client.members();
  const rows = data.map((m) => ({ name: m.display_name ?? "", email: m.email ?? "", id: m.id ?? "" }));
  emit(opts, data, rows, ["name", "email", "id"]);
}

async function cmdItems(client, opts, [project]) {
  const proj = await client.project(project);
  const [stateList, items, assigneeIds] = await Promise.all([
    client.states(proj.id),
    client.workItems(proj.id),
    opts.assignee ? client.memberIds(opts.assignee) : null,
  ]);
  const states = new Map(stateList.map((s) => [s.id, s]));
  let data = filterItems(items, states, {
    assigneeIds,
    stateNames: opts.state ? [opts.state] : null,
    priorities: opts.priority ? [opts.priority] : null,
  });
  if (opts.limit) data = data.slice(0, opts.limit);
  data = data.map((i) => ({ ...i, url: client.browseUrl(`${proj.identifier}-${i.sequence_id}`) }));
  const rows = data.map((i) => ({
    key: `${proj.identifier}-${i.sequence_id}`,
    state: states.get(i.state)?.name ?? "?",
    priority: i.priority ?? "",
    name: i.name,
    url: i.url,
  }));
  emit(opts, data, rows, ["key", "state", "priority", "name", "url"]);
}

async function cmdExport(client, opts, projectNames) {
  let [projects, assigneeIds, memberList] = await Promise.all([
    client.projects(),
    opts.assignee ? client.memberIds(opts.assignee) : null,
    client.members(),
  ]);
  if (projectNames.length) {
    const wanted = new Set(projectNames.map((p) => p.toUpperCase()));
    projects = projects.filter((p) => wanted.has(p.identifier.toUpperCase()));
    const found = new Set(projects.map((p) => p.identifier.toUpperCase()));
    const missing = [...wanted].filter((p) => !found.has(p)).sort();
    if (missing.length) throw new PlaneError(`Unknown project(s): ${missing.join(", ")}`);
  }
  const members = new Map(memberList.map((m) => [m.id, { id: m.id, name: m.display_name ?? null, email: m.email ?? null }]));
  const perProject = await Promise.all(
    projects.map((p) => exportProject(client, p, opts, assigneeIds, members, projectNames.length > 0)),
  );
  const records = perProject.flat();
  const text = JSON.stringify(records, null, 2);
  if (opts.out) {
    await writeFile(opts.out, text + "\n", "utf8");
    console.error(`wrote ${records.length} work items to ${opts.out}`);
  } else {
    console.log(text);
  }
}

async function cmdShow(client, opts, [ref]) {
  const { item: fetched, key } = await client.resolveWorkItem(ref);
  const item = { ...fetched, url: client.browseUrl(key) };
  if (opts.json && !opts.comments) {
    emit(opts, item);
    return;
  }
  const [stateList, comments] = await Promise.all([
    client.states(item.project),
    opts.comments ? client.allPages(client.itemPath(item, "comments/")) : null,
  ]);
  if (opts.json) {
    emit(opts, { ...item, comments });
    return;
  }
  const states = new Map(stateList.map((s) => [s.id, s.name]));
  console.log(`${key}  ${item.name}\n`);
  printFields([
    ["url", item.url],
    ["state", states.get(item.state) ?? item.state],
    ["priority", item.priority ?? "none"],
    ["created", shortTime(item.created_at)],
    ["updated", shortTime(item.updated_at)],
  ]);
  const desc = htmlToText(item.description_html);
  if (desc) console.log("\n" + desc);
  if (comments?.length) console.log(`\n## Comments (${comments.length})`);
  for (const c of comments ?? []) console.log(`\n--- ${shortTime(c.created_at)}\n${htmlToText(c.comment_html)}`);
}

/** Look up state/assignee/label ids at once. On update (current given)
 * assignees and labels are added to what the item already has, unless
 * --replace is set, because Plane's PATCH replaces the whole list. */
async function resolveFields(client, projectId, opts, current = null) {
  const [state, assignees, labels] = await Promise.all([
    opts.state ? client.stateId(projectId, opts.state) : null,
    opts.assignee ? client.memberIds(opts.assignee) : null,
    opts.label ? client.labelIds(projectId, opts.label) : null,
  ]);
  const keep = current !== null && !opts.replace;
  const merge = (fresh, existing) => [...new Set([...fresh, ...(keep ? existing ?? [] : [])])].sort();
  const fields = {};
  if (state) fields.state = state;
  if (assignees) fields.assignees = merge(assignees, current?.assignees);
  if (labels) fields.labels = merge(labels, current?.labels);
  return fields;
}

/** Title and description HTML for create, from --from-ticket or the name
 * argument plus --desc/--desc-file. */
async function titleAndDescription(opts, name) {
  if (opts["from-ticket"]) {
    if (name || opts.desc != null || opts["desc-file"] != null) {
      throw new PlaneError("--from-ticket already holds the title and description; drop the name and --desc options.");
    }
    const [title, text] = parseTicket(await readSource(opts["from-ticket"]));
    return [title, text ? markdownToHtml(text) : null];
  }
  if (!name) throw new PlaneError("Give the work item a name, or use --from-ticket.");
  return [name, await bodyHtml(opts.desc, opts["desc-file"], opts.format)];
}

/** Stop before creating when a similar title exists, unless --force. */
async function checkDuplicates(client, title, opts) {
  const matches = await similarItems(client, title);
  if (!matches.length) return;
  console.error("Possible duplicates:");
  for (const { key, name, score } of matches) console.error(`  ${key}  ${name}  (${Math.round(score * 100)}% similar)`);
  if (!(opts.force || opts["dry-run"])) throw new PlaneError("Not created. Re-run with --force if this is a different issue.");
}

async function cmdCreate(client, opts, [project, name]) {
  const [title, description] = await titleAndDescription(opts, name);
  const body = { name: title };
  if (description) body.description_html = description;
  if (opts.priority) body.priority = opts.priority;
  const needsLookup = opts.state || opts.assignee || opts.label;
  if (opts["dry-run"] && !needsLookup && !client.apiKey) {
    // No key: still render the body offline so the HTML can be checked.
    printDryRun("POST", `project ${project}`, body);
    return;
  }
  // The duplicate search and the project lookup don't depend on each other.
  const [, proj] = await Promise.all([opts.force ? null : checkDuplicates(client, title, opts), client.project(project)]);
  Object.assign(body, await resolveFields(client, proj.id, opts));
  if (opts["dry-run"]) {
    printDryRun("POST", `project ${proj.identifier}`, body);
    return;
  }
  const item = await client.request("POST", client.ws(`projects/${proj.id}/work-items/`), { body });
  const key = `${proj.identifier}-${item.sequence_id}`;
  console.log(`created ${key}: ${item.name}`);
  console.log(client.browseUrl(key));
}

async function cmdLink(client, opts, [ref, url]) {
  const { item, key } = await client.resolveWorkItem(ref);
  const body = { url };
  if (opts.title) body.title = opts.title;
  await client.request("POST", client.itemPath(item, "links/"), { body });
  console.log(`linked ${url} to ${key}`);
}

async function cmdUpdate(client, opts, [ref]) {
  const body = {};
  if (opts.name) body.name = opts.name;
  if (opts.priority) body.priority = opts.priority;
  const description = await bodyHtml(opts.desc, opts["desc-file"], opts.format);
  if (description) body.description_html = description;
  if (!Object.keys(body).length && !(opts.state || opts.assignee || opts.label)) {
    throw new PlaneError("Nothing to update. Pass --name, --state, --priority, --assignee, --label, --desc or --desc-file.");
  }
  const { item, key } = await client.resolveWorkItem(ref);
  Object.assign(body, await resolveFields(client, item.project, opts, item));
  if (opts["dry-run"]) {
    printDryRun("PATCH", key, body);
    return;
  }
  await client.request("PATCH", client.itemPath(item), { body });
  console.log(`updated ${key}: ${Object.keys(body).join(", ")}`);
}

async function cmdComment(client, opts, [ref, text]) {
  const comment = await bodyHtml(text ?? null, opts.file, opts.format);
  if (!comment) throw new PlaneError("Pass the comment text or --file.");
  const body = { comment_html: comment };
  if (opts["dry-run"]) {
    printDryRun("POST comment", displayRef(ref, client), body);
    return;
  }
  const { item, key } = await client.resolveWorkItem(ref);
  await client.request("POST", client.itemPath(item, "comments/"), { body });
  console.log(`commented on ${key}`);
}

async function cmdPage(client, opts, [project, name]) {
  const body = { name };
  const content = await bodyHtml(null, opts.file, opts.format);
  if (content) body.description_html = content;
  if (opts["dry-run"] && !client.apiKey) {
    // No key: still render the body offline so the HTML can be checked.
    printDryRun("POST", `project ${project} page`, body);
    return;
  }
  const proj = await client.project(project);
  if (opts["dry-run"]) {
    printDryRun("POST", `project ${proj.identifier} page`, body);
    return;
  }
  const page = await client.request("POST", client.ws(`projects/${proj.id}/pages/`), { body });
  console.log(`created page: ${page.name}`);
  console.log(client.pageUrl(proj.id, page.id));
}

async function cmdPages(client, opts, [project, ref]) {
  // pages is a read command except for the change flags, so it checks
  // --write itself. Only one change flag per call.
  const flags = ["--delete", "--archive", "--unarchive", "--public", "--private"];
  const chosen = flags.filter((f) => opts[f.slice(2)]);
  if (chosen.length > 1) throw new PlaneError(`Pass only one of ${flags.join(", ")}.`);
  const action = chosen[0] ?? null;
  if (action && !(opts.write || opts["dry-run"])) {
    throw new PlaneError(`'${action}' changes Plane data. Re-run with --write, or use --dry-run to preview it.`);
  }
  if (action && !ref) throw new PlaneError(`Give the page name or id to change: pages PROJECT "name" ${action}`);
  if (ref && opts.search) throw new PlaneError("Pass a page name or --search, not both.");
  const proj = await client.project(project);
  let pages = await client.allPages(client.ws(`projects/${proj.id}/pages/`));
  if (!ref) {
    if (opts.search) {
      const needle = opts.search.toLowerCase();
      pages = pages.filter((p) => (p.name ?? "").toLowerCase().includes(needle));
    }
    const rows = pages.map((p) => ({
      name: p.name ?? "",
      updated: shortTime(p.updated_at),
      id: p.id,
      url: client.pageUrl(proj.id, p.id),
    }));
    emit(opts, pages, rows, ["name", "updated", "id", "url"]);
    return;
  }
  let exact = pages.filter((p) => (p.name ?? "").toLowerCase() === ref.toLowerCase() || p.id === ref);
  if (!exact.length && /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(ref)) {
    // A UUID not in the list still gets a try: archived pages may not be
    // listed, so --unarchive has to work off-list.
    exact = [{ id: ref, name: ref }];
  }
  if (!exact.length) {
    throw new PlaneError(`No page '${ref}' in ${proj.identifier}. Run 'pages ${proj.identifier}' to list them.`);
  }
  if (exact.length > 1) {
    throw new PlaneError(`Several pages named '${ref}'. Pick one by id: ${exact.map((p) => p.id).join(", ")}`);
  }
  const found = exact[0];
  if (action) {
    const calls = {
      "--delete": ["DELETE", "", undefined, "deleted"],
      "--archive": ["POST", "archive/", undefined, "archived"],
      // v1 API: archive is POST archive/, unarchive is DELETE archive/.
      "--unarchive": ["DELETE", "archive/", undefined, "unarchived"],
      "--public": ["PATCH", "", { access: 0 }, "made public"],
      "--private": ["PATCH", "", { access: 1 }, "made private"],
    };
    const [method, suffix, body, verb] = calls[action];
    if (opts["dry-run"]) {
      printDryRun(method, `project ${proj.identifier} page ${found.id}`, body);
      return;
    }
    await client.request(method, client.ws(`projects/${proj.id}/pages/${found.id}/${suffix}`), { body });
    console.log(`${verb} page: ${found.name ?? found.id}`);
    return;
  }
  const page = await client.request("GET", client.ws(`projects/${proj.id}/pages/${found.id}/`));
  if (opts.json) {
    emit(opts, page);
    return;
  }
  console.log(`${page.name}\n`);
  printFields([
    ["url", client.pageUrl(proj.id, page.id)],
    ["updated", shortTime(page.updated_at)],
    ["id", page.id],
  ]);
  const text = htmlToText(page.description_html);
  if (text) console.log("\n" + text);
}

async function cmdSearch(client, opts, [query]) {
  const hits = await client.search(query, opts.limit);
  const data = hits.map((r) => {
    const key = `${r.project__identifier ?? "?"}-${r.sequence_id ?? "?"}`;
    return { ...r, key, url: r.project__identifier ? client.browseUrl(key) : null };
  });
  const rows = data.map((r) => ({ key: r.key, name: r.name ?? "", url: r.url ?? "" }));
  emit(opts, data, rows, ["key", "name", "url"]);
}

// --- argument parsing --------------------------------------------------------------
//
// Each command declares its positionals and options; util.parseArgs does the
// parsing, and this table also drives validation (choices, ints) and --help.

const opt = (type, help, extra = {}) => ({ type, help, ...extra });
const TEXT_FORMAT = opt("string", "how to read the text: auto (by extension), text, markdown or html", {
  choices: FORMATS,
  default: "auto",
});
const DRY_RUN = opt("boolean", "print the request body instead of sending it");
const ASSIGNEE = opt("string", "'me', an email, a display name or a member id; repeatable", { multiple: true });
const LABEL = opt("string", "label name; repeatable", { multiple: true });

const GLOBAL_OPTIONS = {
  json: opt("boolean", "print raw JSON"),
  write: opt("boolean", "allow commands that change Plane data (create, update, comment, link, page)"),
  concurrency: opt("string", "requests in flight at once (default 8; Plane allows 60/minute)", { int: true, default: "8" }),
  url: opt("string", "Plane instance URL (overrides PLANE_URL)"),
  workspace: opt("string", "Plane workspace slug (overrides PLANE_WORKSPACE)"),
  "api-key": opt("string", "Plane API key (overrides PLANE_API_KEY; may stay in shell history)"),
  "api-key-file": opt("string", "read the Plane API key from PATH (overrides PLANE_API_KEY_FILE)"),
  help: opt("boolean", "show help", { short: "h" }),
};
const CONFIG_OPTION_NAMES = ["url", "workspace", "api-key", "api-key-file"];

const COMMANDS = {
  me: { help: "who am I", run: cmdMe },
  projects: { help: "list projects", run: cmdProjects },
  members: { help: "list workspace members", run: cmdMembers },
  labels: { help: "list labels of a project", args: ["project"], run: cmdLabels },
  states: { help: "list states of a project", args: ["project"], run: cmdStates },
  items: {
    help: "list work items in a project",
    args: ["project"],
    options: {
      state: opt("string", "filter by state name"),
      priority: opt("string", "filter by priority", { choices: PRIORITIES }),
      assignee: ASSIGNEE,
      limit: opt("string", "max items to show after filtering (default 200, 0 = all)", { int: true, default: "200" }),
    },
    run: cmdItems,
  },
  export: {
    help: "export work items as JSON, with filters",
    args: ["project..."],
    options: {
      assignee: ASSIGNEE,
      state: opt("string", "state name; repeatable", { multiple: true }),
      priority: opt("string", "repeatable", { multiple: true, choices: PRIORITIES }),
      open: opt("boolean", "skip items in a completed or cancelled state"),
      "with-description": opt("boolean", "include description_html (slower, bigger file)"),
      out: opt("string", "write to a file instead of stdout"),
    },
    run: cmdExport,
  },
  show: {
    help: "show one work item",
    args: ["ticket"],
    options: { comments: opt("boolean", "include comments") },
    run: cmdShow,
  },
  create: {
    help: "create a work item",
    args: ["project", "name?"],
    options: {
      "from-ticket": opt("string", "markdown ticket: title from its '**Summary:**' line, the rest is the description"),
      desc: opt("string", "description as inline text"),
      "desc-file": opt("string", "read the description from a file ('-' = stdin)"),
      format: TEXT_FORMAT,
      "dry-run": DRY_RUN,
      state: opt("string", "state name"),
      priority: opt("string", "priority", { choices: PRIORITIES }),
      assignee: ASSIGNEE,
      label: LABEL,
      force: opt("boolean", "create even when similar titles exist"),
    },
    run: cmdCreate,
  },
  update: {
    help: "update a work item",
    args: ["ticket"],
    options: {
      name: opt("string", "new title"),
      desc: opt("string", "description as inline text (replaces the old one)"),
      "desc-file": opt("string", "read the description from a file ('-' = stdin)"),
      format: TEXT_FORMAT,
      "dry-run": DRY_RUN,
      state: opt("string", "state name"),
      priority: opt("string", "priority", { choices: PRIORITIES }),
      assignee: ASSIGNEE,
      label: LABEL,
      replace: opt("boolean", "replace assignees/labels instead of adding to them"),
    },
    run: cmdUpdate,
  },
  link: {
    help: "attach a URL (PR, commit, doc) to a work item",
    args: ["ticket", "url"],
    options: { title: opt("string", "text shown for the link") },
    run: cmdLink,
  },
  comment: {
    help: "add a comment",
    args: ["ticket", "text?"],
    options: {
      file: opt("string", "read the comment from a file ('-' = stdin)"),
      format: TEXT_FORMAT,
      "dry-run": DRY_RUN,
    },
    run: cmdComment,
  },
  page: {
    help: "create a wiki page in a project",
    args: ["project", "name"],
    options: {
      file: opt("string", "read the page content from a file ('-' = stdin)"),
      format: TEXT_FORMAT,
      "dry-run": DRY_RUN,
    },
    run: cmdPage,
  },
  pages: {
    help: "list wiki pages of a project; give a name or id to show one",
    args: ["project", "page?"],
    options: {
      search: opt("string", "list only pages whose name contains this text"),
      delete: opt("boolean", "delete the named page (needs --write)"),
      archive: opt("boolean", "archive the named page (needs --write)"),
      unarchive: opt("boolean", "unarchive the named page (needs --write)"),
      public: opt("boolean", "make the named page public (needs --write)"),
      private: opt("boolean", "make the named page private (needs --write)"),
      "dry-run": DRY_RUN,
      write: opt("boolean", "allow this command to change Plane data"),
    },
    run: cmdPages,
  },
  search: {
    help: "search work items across the workspace",
    args: ["query"],
    options: { limit: opt("string", "max results (default 20)", { int: true, default: "20" }) },
    run: cmdSearch,
  },
};

class UsageError extends Error {}

function describeOptions(options) {
  return Object.entries(options)
    .map(([name, o]) => {
      const flag = `--${name}${o.type === "string" ? " VALUE" : ""}`;
      const choices = o.choices ? ` {${o.choices.join(",")}}` : "";
      return `  ${flag.padEnd(24)} ${o.help}${choices}`;
    })
    .join("\n");
}

function usage(name) {
  if (!name) {
    const list = Object.entries(COMMANDS)
      .map(([cmd, spec]) => `  ${cmd.padEnd(10)} ${spec.help}`)
      .join("\n");
    return `usage: plane_cli.mjs [global options] <command> [args]\n\nCLI for a Plane workspace.\n\ncommands:\n${list}\n\nglobal options:\n${describeOptions(GLOBAL_OPTIONS)}`;
  }
  const spec = COMMANDS[name];
  const args = (spec.args ?? []).map((a) => (a.endsWith("?") ? `[${a.slice(0, -1)}]` : a.endsWith("...") ? `[${a}]` : a));
  return `usage: plane_cli.mjs ${name} ${args.join(" ")}\n\n${spec.help}\n\noptions:\n${describeOptions(commandOptions(name))}`;
}

/** Options a command accepts: its own, plus the instance/auth flags, --json
 * and --help after any command and --write after the write commands. Used for
 * parsing and help. */
function commandOptions(name) {
  const options = { ...(COMMANDS[name].options ?? {}) };
  if (WRITE_COMMANDS.has(name)) options.write = opt("boolean", "allow this command to change Plane data");
  const config = Object.fromEntries(CONFIG_OPTION_NAMES.map((key) => [key, GLOBAL_OPTIONS[key]]));
  return { ...options, ...config, json: GLOBAL_OPTIONS.json, help: GLOBAL_OPTIONS.help };
}

/** Turn a spec into util.parseArgs options (it only knows type/multiple/short/default). */
function toParseArgs(options) {
  return Object.fromEntries(
    Object.entries(options).map(([name, o]) => {
      const config = { type: o.type };
      if (o.multiple) config.multiple = true;
      if (o.short) config.short = o.short;
      if (o.default !== undefined) config.default = o.default;
      return [name, config];
    }),
  );
}

/** Check choices and convert int options. Returns the cleaned values. */
function validate(values, options) {
  for (const [name, o] of Object.entries(options)) {
    const value = values[name];
    if (value === undefined) continue;
    const list = Array.isArray(value) ? value : [value];
    if (o.choices) {
      const bad = list.find((v) => !o.choices.includes(v));
      if (bad !== undefined) throw new UsageError(`--${name}: invalid choice '${bad}' (choose from ${o.choices.join(", ")})`);
    }
    if (o.int) {
      const number = Number(value);
      if (!Number.isInteger(number) || number < 0) throw new UsageError(`--${name}: expected a whole number, got '${value}'`);
      values[name] = number;
    }
  }
  return values;
}

function checkPositionals(name, positionals) {
  const declared = COMMANDS[name].args ?? [];
  const variadic = declared.some((a) => a.endsWith("..."));
  const required = declared.filter((a) => !a.endsWith("?") && !a.endsWith("...")).length;
  if (positionals.length < required) throw new UsageError(`${name}: missing ${declared.slice(positionals.length)[0]}`);
  if (!variadic && positionals.length > declared.length) {
    throw new UsageError(`${name}: unexpected argument '${positionals[declared.length]}'`);
  }
}

/** Index of the command name: the first token that is neither a global
 * option nor the value of one (e.g. the "12" in "--concurrency 12"). */
function findCommand(argv) {
  for (let i = 0; i < argv.length; i++) {
    const token = argv[i];
    if (!token.startsWith("-")) return i;
    const spec = GLOBAL_OPTIONS[token.replace(/^--?/, "")];
    if (spec?.type === "string" && !token.includes("=")) i++; // skip its value
  }
  return -1;
}

/** Global options come before the command, command options after it. */
function parseCommandLine(argv) {
  const commandIndex = findCommand(argv);
  const globalTokens = commandIndex === -1 ? argv : argv.slice(0, commandIndex);
  const { values: globals } = parseArgs({ args: globalTokens, options: toParseArgs(GLOBAL_OPTIONS), strict: true });
  validate(globals, GLOBAL_OPTIONS);
  const name = commandIndex === -1 ? null : argv[commandIndex];
  if (!name) return { globals, name: null };
  if (!COMMANDS[name]) throw new UsageError(`unknown command '${name}' (choose from ${Object.keys(COMMANDS).join(", ")})`);
  const options = commandOptions(name);
  const { values, positionals } = parseArgs({
    args: argv.slice(commandIndex + 1),
    options: toParseArgs(options),
    allowPositionals: true,
    strict: true,
  });
  validate(values, options);
  // Instance/auth flags may be given before or after the command. Move the
  // after-command values into the same place as the before-command ones.
  for (const key of CONFIG_OPTION_NAMES) {
    if (values[key] !== undefined) {
      globals[key] = values[key];
      delete values[key];
    }
  }
  return { globals, name, values, positionals };
}

async function readApiKeyFile(path) {
  const expanded = path.startsWith("~/") ? join(homedir(), path.slice(2)) : path;
  try {
    return (await readFile(expanded, "utf8")).trim() || null;
  } catch (err) {
    if (err.code === "ENOENT") return null;
    throw new PlaneError(`Cannot read API key file ${expanded}: ${err.message}`);
  }
}

async function loadApiKey(globals) {
  if (globals["api-key"]?.trim()) return globals["api-key"].trim();
  if (globals["api-key-file"]) return readApiKeyFile(globals["api-key-file"]);
  if (process.env.PLANE_API_KEY?.trim()) return process.env.PLANE_API_KEY.trim();
  return readApiKeyFile(process.env.PLANE_API_KEY_FILE || join(homedir(), ".config/plane/api_key"));
}

function instanceConfig(globals) {
  const baseUrl = (globals.url || process.env.PLANE_URL || "").trim();
  const workspace = (globals.workspace || process.env.PLANE_WORKSPACE || "").trim();
  const missing = [];
  if (!baseUrl) missing.push("--url or PLANE_URL");
  if (!workspace) missing.push("--workspace or PLANE_WORKSPACE");
  if (missing.length) {
    throw new PlaneError(`Set ${missing.join(" and ")} to choose the Plane instance and workspace.`);
  }
  return { baseUrl, workspace };
}

async function main(argv) {
  let parsed;
  try {
    parsed = parseCommandLine(argv);
  } catch (err) {
    console.error(`error: ${err.message}\n\n${usage(null)}`);
    return 2;
  }
  const { globals, name, values, positionals } = parsed;
  if (!name || (globals.help && !name)) {
    console.log(usage(null));
    return name || globals.help ? 0 : 2;
  }
  if (values.help) {
    console.log(usage(name));
    return 0;
  }
  try {
    checkPositionals(name, positionals);
    const write = Boolean(values.write || globals.write);
    // Refuse a write command up front, before any request, unless --write
    // (or --dry-run, which only previews) was given.
    if (WRITE_COMMANDS.has(name) && !write && !values["dry-run"]) {
      throw new PlaneError(`'${name}' changes Plane data. Re-run with --write, or use --dry-run to preview it.`);
    }
    const { baseUrl, workspace } = instanceConfig(globals);
    const client = new PlaneClient({
      baseUrl,
      workspace,
      apiKey: await loadApiKey(globals),
      concurrency: globals.concurrency,
      allowWrites: write,
    });
    await COMMANDS[name].run(client, { ...values, json: values.json || globals.json, write }, positionals);
    return 0;
  } catch (err) {
    if (err instanceof UsageError) {
      console.error(`error: ${err.message}\n\n${usage(name)}`);
      return 2;
    }
    if (err instanceof PlaneError) {
      console.error(`error: ${err.message}`);
      return 1;
    }
    throw err;
  }
}

// Exported for tests; the CLI runs only when this file is executed directly.
export { markdownToHtml, textToHtml, htmlToText, inlineMarkdown, parseTicket, normalizeTitle, similarity, filterItems, parseWorkItemRef, parseCommandLine, loadApiKey, instanceConfig, PlaneClient };

if (import.meta.url === `file://${process.argv[1]}` || process.argv[1]?.endsWith("plane_cli.mjs")) {
  // Exit right away so in-flight requests from a failed batch don't keep the
  // process alive after the error is printed.
  main(process.argv.slice(2)).then((code) => process.exit(code));
}
