#!/usr/bin/env python3
"""Small CLI for a Plane instance.

Stdlib only, asyncio throughout (no threads).

Read-only unless --write is given: create, update, comment, link and page
refuse to run without it (--dry-run needs none).

Auth: pass --api-key or --api-key-file, set PLANE_API_KEY, or save the key in
~/.config/plane/api_key (override the path with PLANE_API_KEY_FILE).
Instance: pass --url and --workspace, or set PLANE_URL (for example
https://plane.example.com) and PLANE_WORKSPACE (the workspace slug).

Examples:
  plane_cli.py me
  plane_cli.py projects
  plane_cli.py items ABC --state "In Progress"
  plane_cli.py show ABC-123
  plane_cli.py create ABC "Fix login bug" --priority high --desc "Steps..." --write
  plane_cli.py create ABC "Fix login bug" --desc-file ticket.md --dry-run
  plane_cli.py --write create ABC --from-ticket ticket.md --assignee me --priority high
  plane_cli.py items ABC --assignee me
  plane_cli.py export --assignee me --open --out mine.json
  plane_cli.py link ABC-123 https://github.com/org/repo/pull/42 --title "Fix PR" --write
  plane_cli.py update ABC-123 --state Done --write
  plane_cli.py update ABC-123 --desc-file notes.md
  plane_cli.py update ABC-123 --assignee me --label Bug
  plane_cli.py labels ABC
  plane_cli.py comment ABC-123 --file - < note.md
  plane_cli.py comment ABC-123 "Deployed to staging" --write
  plane_cli.py page ABC "Release notes" --file notes.md --write
  plane_cli.py page ABC "Scratch" --file - --write < note.md
  plane_cli.py pages ABC
  plane_cli.py pages ABC "Release notes"
  plane_cli.py pages ABC "Old draft" --delete --write
  plane_cli.py pages ABC "Draft" --archive --write
  plane_cli.py pages ABC "Team notes" --private --write
  plane_cli.py search "login"
"""

import argparse
import asyncio
import difflib
import html
import json
import os
import re
import shutil
import ssl
import sys
import urllib.parse
from html.parser import HTMLParser

PRIORITIES = ["urgent", "high", "medium", "low", "none"]
FORMATS = ["auto", "text", "markdown", "html"]
# Plane state groups that mean the work is finished.
CLOSED_STATE_GROUPS = {"completed", "cancelled"}
# Statuses worth retrying. 429 means Plane refused the request before doing
# anything, so it is the only one safe to retry for writes (POST/PATCH):
# after a 5xx or a dropped connection the write may already have happened.
RETRY_STATUSES = {429, 502, 503, 504}
SAFE_METHODS = {"GET", "HEAD"}
# Commands that change Plane data. They run only with --write (or --dry-run).
WRITE_COMMANDS = {"create", "update", "comment", "link", "page"}
NO_KEY_MESSAGE = (
    "No API key. Pass --api-key, set PLANE_API_KEY, or save it in "
    "~/.config/plane/api_key (create one in Plane: Profile settings > API tokens)."
)


class PlaneError(Exception):
    def __init__(self, message, status=None):
        super().__init__(message)
        self.status = status  # HTTP status code, when the error came from the API


# --- HTTP over asyncio streams --------------------------------------------
#
# The standard library has no async HTTP client, so the client speaks just
# enough HTTP/1.1 over asyncio.open_connection: one connection per request
# ("Connection: close"), identity encoding, chunked bodies decoded.


def dechunk(data):
    """Decode an HTTP/1.1 chunked body."""
    out, pos = bytearray(), 0
    while True:
        end = data.index(b"\r\n", pos)
        size = int(data[pos:end].split(b";")[0], 16)
        if size == 0:
            return bytes(out)
        start = end + 2
        out += data[start : start + size]
        pos = start + size + 2


def parse_response(raw):
    """Split a raw HTTP response into (status, headers, body)."""
    head, _, body = raw.partition(b"\r\n\r\n")
    lines = head.decode("latin-1").split("\r\n")
    status = int(lines[0].split()[1])
    headers = {}
    for line in lines[1:]:
        name, _, value = line.partition(":")
        headers[name.strip().lower()] = value.strip()
    if headers.get("transfer-encoding", "").lower() == "chunked":
        body = dechunk(body)
    return status, headers, body


async def gather_all(*awaitables):
    """Run awaitables concurrently and return their results in order. Unlike
    asyncio.gather, the first failure cancels the rest (TaskGroup), and a
    PlaneError comes out as itself rather than inside an ExceptionGroup."""
    try:
        async with asyncio.TaskGroup() as group:
            tasks = [group.create_task(a) for a in awaitables]
    except* PlaneError as errors:
        raise errors.exceptions[0] from None
    return [task.result() for task in tasks]


async def nothing():
    """Placeholder for an optional lookup inside gather_all."""
    return None


class PlaneClient:
    """Async wrapper over Plane's public REST API (/api/v1, X-Api-Key header).
    A semaphore caps requests in flight (Plane allows 60 requests/minute per key)."""

    # Fields a listing needs; asking only for these keeps 1000-item pages fast.
    LIST_FIELDS = "id,sequence_id,name,state,priority,assignees,labels,created_at,updated_at,start_date,target_date"

    def __init__(self, base_url, workspace, api_key, concurrency=8, retries=4, timeout=60, allow_writes=False):
        url = urllib.parse.urlsplit(base_url.rstrip("/"))
        if url.scheme != "https":
            raise PlaneError(f"Plane URL must be https, got {base_url}")
        self.base_url = base_url.rstrip("/")
        self.workspace = workspace
        self.api_key = api_key
        self.host = url.hostname
        self.port = url.port or 443
        self.api_path = f"{url.path}/api/v1"
        self.ssl = ssl.create_default_context()
        self.limit = asyncio.Semaphore(concurrency)
        self.retries = retries
        self.timeout = timeout
        self.allow_writes = allow_writes

    # --- transport -------------------------------------------------------

    async def _send(self, method, target, payload):
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(self.host, self.port, ssl=self.ssl), self.timeout
        )
        try:
            head = [
                f"{method} {target} HTTP/1.1",
                f"Host: {self.host}",
                f"X-Api-Key: {self.api_key}",
                "Accept: application/json",
                "Accept-Encoding: identity",
                # Some Cloudflare deployments reject default Python agents (error 1010).
                "User-Agent: plane-cli/1.0",
                "Connection: close",
            ]
            if payload is not None:
                head += ["Content-Type: application/json", f"Content-Length: {len(payload)}"]
            writer.write(("\r\n".join(head) + "\r\n\r\n").encode("latin-1") + (payload or b""))
            await writer.drain()
            raw = await asyncio.wait_for(reader.read(), self.timeout)
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except (ssl.SSLError, ConnectionError):
                pass  # servers often close TLS without a clean shutdown
        return parse_response(raw)

    async def request(self, method, path, params=None, body=None):
        # Checked here, not in __init__, so --dry-run works without a key.
        if not self.api_key:
            raise PlaneError(NO_KEY_MESSAGE)
        # Second line of defence behind the command check in run(): no write
        # leaves this client unless --write was given.
        if method not in SAFE_METHODS and not self.allow_writes:
            raise PlaneError(f"Refusing {method} {path}: write operations need --write.")
        query = urllib.parse.urlencode({k: v for k, v in (params or {}).items() if v is not None})
        target = f"{self.api_path}/{path.lstrip('/')}" + (f"?{query}" if query else "")
        payload = json.dumps(body).encode() if body is not None else None
        safe = method in SAFE_METHODS
        for attempt in range(self.retries + 1):
            last_try = attempt == self.retries
            async with self.limit:
                try:
                    status, headers, data = await self._send(method, target, payload)
                except (OSError, asyncio.TimeoutError) as err:
                    if not safe or last_try:
                        raise PlaneError(f"{method} {target} failed: {err!r}") from None
                    await asyncio.sleep(2**attempt)
                    continue
            retryable = status == 429 or (safe and status in RETRY_STATUSES)
            if retryable and not last_try:
                # Sleep outside the semaphore so other requests can go ahead.
                await asyncio.sleep(float(headers.get("retry-after") or 2**attempt))
                continue
            if status >= 400:
                hint = " (rate limit: 60 requests/minute per key)" if status == 429 else ""
                detail = data.decode(errors="replace")[:500]
                raise PlaneError(f"{method} {target} -> HTTP {status}{hint}: {detail}", status=status)
            return json.loads(data) if data else None
        raise AssertionError("unreachable")

    def ws(self, path):
        return f"workspaces/{self.workspace}/{path.lstrip('/')}"

    async def all_pages(self, path, params=None):
        """Every result of a paginated listing. Page 0 gives total_pages; the
        rest are fetched at once by page number (cursor 'per_page:page:0')."""
        params = dict(params or {})
        per_page = params.setdefault("per_page", 1000)
        first = await self.request("GET", path, params)
        if isinstance(first, list):  # some endpoints are not paginated
            return first
        pages = first.get("total_pages") or 1
        rest = await gather_all(
            *(self.request("GET", path, {**params, "cursor": f"{per_page}:{page}:0"}) for page in range(1, pages))
        )
        results = list(first.get("results", []))
        for page in rest:
            results.extend(page.get("results", []))
        # Offset pages can overlap or skip if items change mid-fetch: drop
        # repeats, and say so when the count no longer matches the total.
        unique = list({r["id"]: r for r in results}.values()) if results and "id" in results[0] else results
        expected = first.get("total_count")
        if expected is not None and len(unique) != expected:
            print(f"warning: {path} returned {len(unique)} of {expected} items; re-run if it matters", file=sys.stderr)
        return unique

    # --- lookups -------------------------------------------------------

    async def me(self):
        return await self.request("GET", "users/me/")

    async def projects(self):
        return await self.all_pages(self.ws("projects/"))

    async def project(self, identifier_or_id):
        """Find a project by its short identifier (e.g. ABC) or its UUID."""
        key = identifier_or_id.upper()
        for proj in await self.projects():
            if proj["identifier"].upper() == key or proj["id"] == identifier_or_id:
                return proj
        raise PlaneError(f"No project '{identifier_or_id}' in workspace '{self.workspace}'.")

    async def states(self, project_id):
        return await self.all_pages(self.ws(f"projects/{project_id}/states/"))

    async def state_id(self, project_id, name):
        states = await self.states(project_id)
        for state in states:
            if state["name"].lower() == name.lower():
                return state["id"]
        names = ", ".join(s["name"] for s in states)
        raise PlaneError(f"No state '{name}'. Choose one of: {names}")

    async def members(self):
        return await self.request("GET", self.ws("members/"))

    async def member_ids(self, names):
        """Resolve 'me', emails, display names or UUIDs to member ids."""
        wants_me = any(name.lower() == "me" for name in names)
        members, me = await gather_all(self.members(), self.me() if wants_me else nothing())
        ids = []
        for name in names:
            if name.lower() == "me":
                ids.append(me["id"])
                continue
            matches = [
                m["id"]
                for m in members
                if name.lower() in (m.get("email", "").lower(), m.get("display_name", "").lower(), m.get("id", ""))
            ]
            if len(matches) != 1:
                raise PlaneError(f"No single member matches '{name}'. Run 'members' to see the list.")
            ids.append(matches[0])
        return ids

    async def labels(self, project_id):
        return await self.all_pages(self.ws(f"projects/{project_id}/labels/"))

    async def label_ids(self, project_id, names):
        by_name = {label["name"].lower(): label["id"] for label in await self.labels(project_id)}
        missing = [n for n in names if n.lower() not in by_name]
        if missing:
            raise PlaneError(f"Unknown label(s): {', '.join(missing)}. Run 'labels <project>' to see the list.")
        return [by_name[n.lower()] for n in names]

    async def work_items(self, project_id, with_description=False):
        """All work items of a project, 1000 per page (Plane's max), pages in parallel."""
        fields = self.LIST_FIELDS + (",description_html" if with_description else "")
        return await self.all_pages(self.ws(f"projects/{project_id}/work-items/"), {"per_page": 1000, "fields": fields})

    def browse_url(self, key):
        return f"{self.base_url}/{self.workspace}/browse/{key.upper()}/"

    def page_url(self, project_id, page_id):
        return f"{self.base_url}/{self.workspace}/projects/{project_id}/pages/{page_id}"

    async def search(self, query, limit=20):
        data = await self.request(
            "GET", self.ws("work-items/search/"), {"search": query, "limit": limit, "workspace_search": "true"}
        )
        return data.get("issues", data) if isinstance(data, dict) else data

    async def work_item(self, key):
        """Get a work item by its readable key, e.g. ABC-123."""
        match = re.fullmatch(r"([A-Za-z0-9]+)-(\d+)", key)
        if not match:
            raise PlaneError(f"'{key}' is not a work item key like ABC-123.")
        ident, number = match.groups()
        return await self.request("GET", self.ws(f"work-items/{ident.upper()}-{number}/"))

    def item_path(self, item, suffix=""):
        return self.ws(f"projects/{item['project']}/work-items/{item['id']}/{suffix}")


# --- rich text: plain text / markdown -> HTML ----------------------------
#
# Plane's API stores descriptions and comments as HTML only, so the CLI has to
# convert. The markdown support is a deliberately small subset (what tickets
# use); anything it does not recognise is kept as escaped paragraph text.

_INLINE_CODE = re.compile(r"`([^`]+)`")
_LINK = re.compile(r"\[([^\]]+)\]\(([^)\s]+)\)")
_BOLD = re.compile(r"\*\*(.+?)\*\*")
_ITALIC = re.compile(r"(?<![\w*])[*_](?![\s*_])(.+?)(?<![\s*_])[*_](?![\w*])")
_HEADING = re.compile(r"(#{1,6})\s+(.*)")
_BULLET = re.compile(r"[-*+]\s+(.*)")
_NUMBERED = re.compile(r"\d+[.)]\s+(.*)")


def text_to_html(text):
    """Plain text: blank lines split paragraphs, single newlines become <br>."""
    paragraphs = [p for p in re.split(r"\n\s*\n", text.strip()) if p.strip()]
    return "".join("<p>" + "<br>".join(html.escape(line) for line in p.splitlines()) + "</p>" for p in paragraphs)


def inline_md(text):
    """Escape text, then apply inline markdown. Code spans are protected first
    so their contents are never read as bold/italic/links."""
    spans = []

    def stash(match):
        spans.append(f"<code>{html.escape(match.group(1))}</code>")
        return f"\x00{len(spans) - 1}\x00"

    out = html.escape(_INLINE_CODE.sub(stash, text), quote=False)
    # The text is already escaped here, so unescape the URL before escaping it
    # once more for the attribute (avoids "&amp;amp;").
    out = _LINK.sub(lambda m: f'<a href="{html.escape(html.unescape(m.group(2)))}">{m.group(1)}</a>', out)
    out = _BOLD.sub(r"<strong>\1</strong>", out)
    out = _ITALIC.sub(r"<em>\1</em>", out)
    return re.sub(r"\x00(\d+)\x00", lambda m: spans[int(m.group(1))], out)


def markdown_to_html(text):
    """Convert a markdown subset: headings, paragraphs, - and 1. lists,
    fenced code blocks and inline code/bold/italic/links."""
    out, para, items, list_tag = [], [], [], None
    lines = text.splitlines()

    def flush_para():
        if para:
            out.append("<p>" + "<br>".join(inline_md(line) for line in para) + "</p>")
            para.clear()

    def flush_list():
        nonlocal list_tag
        if items:
            out.append(f"<{list_tag}>" + "".join(f"<li><p>{i}</p></li>" for i in items) + f"</{list_tag}>")
            items.clear()
        list_tag = None

    i = 0
    while i < len(lines):
        line = lines[i]
        stripped = line.strip()
        if stripped.startswith("```"):
            flush_para()
            flush_list()
            lang = stripped[3:].strip()
            code = []
            i += 1
            while i < len(lines) and not lines[i].strip().startswith("```"):
                code.append(lines[i])
                i += 1
            attr = f' class="language-{html.escape(lang)}"' if lang else ""
            out.append(f"<pre><code{attr}>{html.escape(chr(10).join(code))}</code></pre>")
        elif not stripped:
            flush_para()
            flush_list()
        elif match := _HEADING.fullmatch(stripped):
            flush_para()
            flush_list()
            level = len(match.group(1))
            out.append(f"<h{level}>{inline_md(match.group(2))}</h{level}>")
        elif (match := _BULLET.fullmatch(stripped)) or (match := _NUMBERED.fullmatch(stripped)):
            flush_para()
            tag = "ul" if _BULLET.fullmatch(stripped) else "ol"
            if list_tag and list_tag != tag:
                flush_list()
            list_tag = tag
            items.append(inline_md(match.group(1)))
        else:
            flush_list()
            para.append(stripped)
        i += 1
    flush_para()
    flush_list()
    return "".join(out)


def to_html(text, fmt):
    if fmt == "html":
        return text
    if fmt == "markdown":
        return markdown_to_html(text)
    return text_to_html(text)


def read_source(path):
    """Read a file, or stdin when path is '-'."""
    if path == "-":
        return sys.stdin.read()
    try:
        with open(path, encoding="utf-8") as handle:
            return handle.read()
    except OSError as err:
        raise PlaneError(f"Cannot read {path}: {err.strerror}") from None


def resolve_format(fmt, path):
    if fmt != "auto":
        return fmt
    if path and path.lower().endswith((".md", ".markdown")):
        return "markdown"
    if path and path.lower().endswith((".html", ".htm")):
        return "html"
    return "text"


def body_html(inline_text, path, fmt):
    """Return HTML from inline text or a file, or None when neither is given."""
    if inline_text is not None and path is not None:
        raise PlaneError("Pass the text inline or as a file, not both.")
    if path is not None:
        return to_html(read_source(path), resolve_format(fmt, path))
    if inline_text is not None:
        return to_html(inline_text, resolve_format(fmt, None))
    return None


_SUMMARY = re.compile(r"\*\*Summary:\*\*\s*`?(.+?)`?\s*$")


def parse_ticket(text):
    """Split a doc-builder ticket into (title, body). The title comes from the
    '**Summary:** ...' line; everything else is the body."""
    lines = text.splitlines()
    for index, line in enumerate(lines):
        match = _SUMMARY.match(line.strip())
        if match:
            body = "\n".join(lines[:index] + lines[index + 1 :]).strip()
            return match.group(1).strip(), body
    raise PlaneError("No '**Summary:** <title>' line found in the ticket file.")


# --- duplicate check -----------------------------------------------------

_TAGS = re.compile(r"\[[^\]]*\]")


def normalize_title(title):
    """Lower-case, drop [Tag] prefixes and punctuation, for comparing titles."""
    words = re.findall(r"[a-z0-9_]+", _TAGS.sub(" ", title.lower()))
    return " ".join(words)


async def similar_items(client, title, threshold=0.6, limit=5):
    """Work items whose titles look like this one, best match first.
    Searches on the longest words (Plane's search is a substring match),
    all at once, then scores each hit with a fuzzy ratio."""
    wanted = normalize_title(title)
    keywords = sorted(set(wanted.split()), key=len, reverse=True)[:3]
    seen = {}
    for hits in await gather_all(*(client.search(word, limit=50) for word in keywords)):
        for hit in hits:
            key = f"{hit.get('project__identifier', '?')}-{hit.get('sequence_id', '?')}"
            score = difflib.SequenceMatcher(None, wanted, normalize_title(hit.get("name", ""))).ratio()
            if score >= threshold:
                seen[key] = (score, hit.get("name", ""))
    ranked = sorted(seen.items(), key=lambda kv: kv[1][0], reverse=True)
    return [(key, name, score) for key, (score, name) in ranked[:limit]]


# --- output helpers ----------------------------------------------------


class HtmlTextWriter(HTMLParser):
    """Plane HTML -> readable terminal text, shaped like the markdown it
    usually came from: blank lines between blocks, "## " headings, "- " /
    "1. " list items (nested lists indent by two spaces), indented code
    blocks and `inline code`. Plane wraps every list item's text in a <p>, so
    paragraphs inside a list only break the line instead of adding a blank
    one. Same rules as htmlToText in plane_cli.mjs."""

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.lines = []
        self.line = ""
        self.prefix = ""  # put in front of the next line that gets text
        self.continuation = ""  # prefix for later lines of the same list item
        self.lists = []
        self.links = []
        self.in_pre = False

    def handle_data(self, raw):
        if self.in_pre:
            for i, piece in enumerate(raw.split("\n")):
                if i > 0:
                    self.end_line(keep_empty=True)
                self.write(piece, keep_empty=True)
            return
        text = re.sub(r"\s+", " ", raw)
        if not self.line and not text.strip():
            return
        self.write(text if self.line else text.lstrip())

    def write(self, text, keep_empty=False):
        if not self.line and (text or keep_empty):
            self.line = ("    " if self.in_pre else "") + self.prefix
            self.prefix = self.continuation
        self.line += text

    def end_line(self, keep_empty=False):
        done = self.line.rstrip()
        if done.strip() or (keep_empty and self.in_pre):
            self.lines.append(done)
        self.line = ""

    def blank_line(self):
        self.end_line()
        if self.lines and self.lines[-1] != "":
            self.lines.append("")

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        heading = re.fullmatch(r"h([1-6])", tag)
        if heading:
            self.blank_line()
            self.prefix = "#" * int(heading.group(1)) + " "
        elif tag in ("p", "div", "blockquote", "tr"):
            self.end_line()
        elif tag in ("ul", "ol"):
            if not self.lists:
                self.blank_line()
            else:
                self.end_line()
            self.lists.append({"ordered": tag == "ol", "count": 0})
        elif tag == "li":
            self.end_line()
            marker = "- "
            if self.lists and self.lists[-1]["ordered"]:
                self.lists[-1]["count"] += 1
                marker = f"{self.lists[-1]['count']}. "
            indent = "  " * max(0, len(self.lists) - 1)
            self.prefix = indent + marker
            self.continuation = indent + " " * len(marker)
        elif tag == "pre":
            self.blank_line()
            self.in_pre = True
        elif tag == "code" and not self.in_pre:
            self.write("`")
        elif tag == "br":
            self.end_line(keep_empty=True)
        elif tag == "hr":
            self.blank_line()
            self.lines += ["---", ""]
        elif tag in ("td", "th"):
            if self.line:
                self.write(" | ")
        elif tag == "a":
            self.links.append(attrs.get("href") or "")
        elif tag == "img" and attrs.get("alt"):
            self.write(f"[image: {attrs['alt']}]")

    def handle_endtag(self, tag):
        if re.fullmatch(r"h[1-6]", tag) or tag == "pre":
            self.end_line()
            self.in_pre = False
            self.prefix = self.continuation
            self.blank_line()
        elif tag in ("p", "div", "blockquote"):
            if self.lists:
                self.end_line()
            else:
                self.blank_line()
        elif tag in ("ul", "ol"):
            self.end_line()
            if self.lists:
                self.lists.pop()
            if not self.lists:
                self.prefix = self.continuation = ""
                self.blank_line()
        elif tag in ("li", "tr"):
            self.end_line()
        elif tag == "code" and not self.in_pre:
            self.write("`")
        elif tag == "a":
            href = self.links.pop() if self.links else ""
            # Show the target only when the visible text doesn't already say it.
            if href and href not in self.line and not href.startswith("#"):
                self.write(f" ({href})")

    def result(self):
        self.close()
        self.end_line()
        while self.lines and self.lines[-1] == "":
            self.lines.pop()
        while self.lines and self.lines[0] == "":
            self.lines.pop(0)
        return "\n".join(self.lines)


def html_to_text(text):
    writer = HtmlTextWriter()
    writer.feed(text or "")
    return writer.result()


COLUMN_GAP = "  "
MIN_NAME_WIDTH = 20


def clip(text, width):
    """Cut text to width, ending with "…" when something was cut."""
    return text if len(text) <= width else text[: width - 1] + "…"


def column_widths(rows, columns, terminal_width):
    """Column widths for a table. On a terminal, the "name" column shrinks
    (down to MIN_NAME_WIDTH) so a row fits the window without wrapping; when
    output goes to a file or pipe, nothing is cut, so grep and friends see
    full titles."""
    widths = [max(len(col), *(len(str(row.get(col) or "")) for row in rows)) for col in columns]
    if not terminal_width or "name" not in columns:
        return widths
    flex = columns.index("name")
    overflow = sum(widths) + len(COLUMN_GAP) * (len(columns) - 1) - terminal_width
    if overflow > 0:
        widths[flex] = max(MIN_NAME_WIDTH, widths[flex] - overflow)
    return widths


def print_table(rows, columns):
    if not rows:
        print("(none)")
        return
    terminal_width = shutil.get_terminal_size().columns if sys.stdout.isatty() else None
    widths = column_widths(rows, columns, terminal_width)
    last = len(columns) - 1

    def format_row(cells):
        # The last column isn't padded, so lines carry no trailing spaces.
        return COLUMN_GAP.join(
            clip(text, w) if i == last else clip(text, w).ljust(w) for i, (text, w) in enumerate(zip(cells, widths))
        )

    print(format_row([col.upper() for col in columns]))
    for row in rows:
        print(format_row([str(row.get(col) or "") for col in columns]))


def short_time(value):
    """"2026-11-02T03:27:10.488637Z" -> "2026-11-02 03:27 UTC"."""
    match = re.match(r"(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2})", value or "")
    return f"{match.group(1)} {match.group(2)} UTC" if match else (value or "")


def print_fields(fields):
    """"label  value" lines with the values lined up."""
    width = max(len(label) for label, _ in fields)
    for label, value in fields:
        print(f"{label.ljust(width)}  {value}")


def emit(args, data, rows=None, columns=None):
    """Print JSON when --json is given, else a table."""
    if args.json or rows is None:
        print(json.dumps(data, indent=2, ensure_ascii=False))
    else:
        print_table(rows, columns)


def print_dry_run(method, target, body):
    print(f"[dry-run] {method} {target}")
    if body is not None:
        print(json.dumps(body, indent=2, ensure_ascii=False))


# --- filtering and export ----------------------------------------------


def filter_items(items, states, assignee_ids=None, state_names=None, priorities=None, open_only=False):
    """Keep items matching every filter given. `states` maps state id -> state
    record (name, group). Each list filter matches if ANY of its values match."""
    wanted_states = {s.lower() for s in state_names or []}
    kept = []
    for item in items:
        state = states.get(item["state"], {})
        if assignee_ids and not set(assignee_ids) & set(item.get("assignees") or []):
            continue
        if wanted_states and state.get("name", "").lower() not in wanted_states:
            continue
        if priorities and item.get("priority") not in priorities:
            continue
        if open_only and state.get("group") in CLOSED_STATE_GROUPS:
            continue
        kept.append(item)
    return kept


def export_record(client, proj, item, states, members, labels):
    """Flatten a work item into a readable record: names instead of ids."""
    key = f"{proj['identifier']}-{item['sequence_id']}"
    state = states.get(item["state"], {})
    record = {
        "key": key,
        "project": proj["identifier"],
        "name": item["name"],
        "state": state.get("name"),
        "state_group": state.get("group"),
        "priority": item.get("priority"),
        "assignees": [members.get(a, {"id": a}) for a in item.get("assignees") or []],
        "labels": [labels.get(label, label) for label in item.get("labels") or []],
        "start_date": item.get("start_date"),
        "target_date": item.get("target_date"),
        "created_at": item.get("created_at"),
        "updated_at": item.get("updated_at"),
        "url": client.browse_url(key),
        "id": item["id"],
    }
    if "description_html" in item:
        record["description_html"] = item["description_html"]
    return record


async def export_project(client, proj, args, assignee_ids, members):
    """Fetch and filter one project. Returns its export records."""
    try:
        # States first: it is cheap and tells us whether we can read the project.
        states = {s["id"]: s for s in await client.states(proj["id"])}
    except PlaneError as err:
        # Exporting everything: a project you aren't a member of is skipped,
        # not fatal. A project you named explicitly still fails loudly.
        if err.status == 403 and not args.projects:
            print(f"{proj['identifier']}: skipped (no access)", file=sys.stderr)
            return []
        raise
    labels, items = await gather_all(client.labels(proj["id"]), client.work_items(proj["id"], args.with_description))
    labels = {label["id"]: label["name"] for label in labels}
    kept = filter_items(items, states, assignee_ids, args.state, args.priority, args.open)
    print(f"{proj['identifier']}: {len(kept)} of {len(items)}", file=sys.stderr)
    return [export_record(client, proj, item, states, members, labels) for item in kept]


# --- commands ----------------------------------------------------------


async def cmd_me(client, args):
    me = await client.me()
    emit(args, me, [me], ["display_name", "email", "id"])


async def cmd_projects(client, args):
    data = await client.projects()
    rows = [{"identifier": p["identifier"], "name": p["name"], "id": p["id"]} for p in data]
    emit(args, data, rows, ["identifier", "name", "id"])


async def cmd_states(client, args):
    proj = await client.project(args.project)
    data = await client.states(proj["id"])
    rows = [{"name": s["name"], "group": s["group"], "id": s["id"]} for s in data]
    emit(args, data, rows, ["name", "group", "id"])


async def cmd_labels(client, args):
    proj = await client.project(args.project)
    data = await client.labels(proj["id"])
    rows = [{"name": label["name"], "id": label["id"]} for label in data]
    emit(args, data, rows, ["name", "id"])


async def cmd_members(client, args):
    data = await client.members()
    rows = [{"name": m.get("display_name", ""), "email": m.get("email", ""), "id": m.get("id", "")} for m in data]
    emit(args, data, rows, ["name", "email", "id"])


async def cmd_items(client, args):
    proj = await client.project(args.project)
    states, data, assignee_ids = await gather_all(
        client.states(proj["id"]),
        client.work_items(proj["id"]),
        client.member_ids(args.assignee) if args.assignee else nothing(),
    )
    states = {s["id"]: s for s in states}
    data = filter_items(
        data, states, assignee_ids, [args.state] if args.state else None, [args.priority] if args.priority else None
    )
    if args.limit:
        data = data[: args.limit]
    data = [{**i, "url": client.browse_url(f"{proj['identifier']}-{i['sequence_id']}")} for i in data]
    rows = [
        {
            "key": f"{proj['identifier']}-{i['sequence_id']}",
            "state": states.get(i["state"], {}).get("name", "?"),
            "priority": i.get("priority", ""),
            "name": i["name"],
            "url": i["url"],
        }
        for i in data
    ]
    emit(args, data, rows, ["key", "state", "priority", "name", "url"])


async def cmd_export(client, args):
    projects, assignee_ids, members = await gather_all(
        client.projects(),
        client.member_ids(args.assignee) if args.assignee else nothing(),
        client.members(),
    )
    if args.projects:
        wanted = {p.upper() for p in args.projects}
        projects = [p for p in projects if p["identifier"].upper() in wanted]
        missing = wanted - {p["identifier"].upper() for p in projects}
        if missing:
            raise PlaneError(f"Unknown project(s): {', '.join(sorted(missing))}")
    members = {m["id"]: {"id": m["id"], "name": m.get("display_name"), "email": m.get("email")} for m in members}
    per_project = await gather_all(*(export_project(client, p, args, assignee_ids, members) for p in projects))
    records = [record for project_records in per_project for record in project_records]
    text = json.dumps(records, indent=2, ensure_ascii=False)
    if args.out:
        with open(args.out, "w", encoding="utf-8") as handle:
            handle.write(text + "\n")
        print(f"wrote {len(records)} work items to {args.out}", file=sys.stderr)
    else:
        print(text)


async def cmd_show(client, args):
    item = {**await client.work_item(args.key), "url": client.browse_url(args.key)}
    if args.json and not args.comments:
        emit(args, item)
        return
    states, comments = await gather_all(
        client.states(item["project"]),
        client.all_pages(client.item_path(item, "comments/")) if args.comments else nothing(),
    )
    if args.json:
        emit(args, {**item, "comments": comments})
        return
    states = {s["id"]: s["name"] for s in states}
    print(f"{args.key.upper()}  {item['name']}\n")
    print_fields(
        [
            ("url", item["url"]),
            ("state", states.get(item["state"], item["state"])),
            ("priority", item.get("priority") or "none"),
            ("created", short_time(item.get("created_at"))),
            ("updated", short_time(item.get("updated_at"))),
        ]
    )
    desc = html_to_text(item.get("description_html"))
    if desc:
        print("\n" + desc)
    if comments:
        print(f"\n## Comments ({len(comments)})")
    for c in comments or []:
        print(f"\n--- {short_time(c.get('created_at'))}\n{html_to_text(c.get('comment_html'))}")


async def resolve_fields(client, project_id, args, current=None):
    """Look up state/assignee/label ids at once. On update (current given)
    assignees and labels are added to what the item already has, unless
    --replace is set, because Plane's PATCH replaces the whole list."""
    state, assignees, labels = await gather_all(
        client.state_id(project_id, args.state) if args.state else nothing(),
        client.member_ids(args.assignee) if args.assignee else nothing(),
        client.label_ids(project_id, args.label) if args.label else nothing(),
    )
    keep = current is not None and not getattr(args, "replace", False)
    fields = {}
    if state:
        fields["state"] = state
    if assignees:
        fields["assignees"] = sorted(set(assignees) | set(current.get("assignees", []) if keep else []))
    if labels:
        fields["labels"] = sorted(set(labels) | set(current.get("labels", []) if keep else []))
    return fields


def title_and_description(args):
    """Work out the title and description HTML for create, from either
    --from-ticket or the name argument plus --desc/--desc-file."""
    if args.from_ticket:
        if args.name or args.desc is not None or args.desc_file is not None:
            raise PlaneError("--from-ticket already holds the title and description; drop the name and --desc options.")
        title, text = parse_ticket(read_source(args.from_ticket))
        return title, to_html(text, "markdown") if text else None
    if not args.name:
        raise PlaneError("Give the work item a name, or use --from-ticket.")
    return args.name, body_html(args.desc, args.desc_file, args.format)


async def check_duplicates(client, title, args):
    """Stop before creating when a similar title exists, unless --force."""
    matches = await similar_items(client, title)
    if not matches:
        return
    print("Possible duplicates:", file=sys.stderr)
    for key, name, score in matches:
        print(f"  {key}  {name}  ({score:.0%} similar)", file=sys.stderr)
    if not (args.force or args.dry_run):
        raise PlaneError("Not created. Re-run with --force if this is a different issue.")


async def cmd_create(client, args):
    title, description = title_and_description(args)
    body = {"name": title}
    if description:
        body["description_html"] = description
    if args.priority:
        body["priority"] = args.priority
    needs_lookup = args.state or args.assignee or args.label
    if args.dry_run and not needs_lookup and not client.api_key:
        # No key: still render the body offline so the HTML can be checked.
        print_dry_run("POST", f"project {args.project}", body)
        return
    # The duplicate search and the project lookup don't depend on each other.
    _, proj = await gather_all(
        check_duplicates(client, title, args) if not args.force else nothing(), client.project(args.project)
    )
    body.update(await resolve_fields(client, proj["id"], args))
    if args.dry_run:
        print_dry_run("POST", f"project {proj['identifier']}", body)
        return
    item = await client.request("POST", client.ws(f"projects/{proj['id']}/work-items/"), body=body)
    key = f"{proj['identifier']}-{item['sequence_id']}"
    print(f"created {key}: {item['name']}")
    print(client.browse_url(key))


async def cmd_link(client, args):
    item = await client.work_item(args.key)
    body = {"url": args.url}
    if args.title:
        body["title"] = args.title
    await client.request("POST", client.item_path(item, "links/"), body=body)
    print(f"linked {args.url} to {args.key.upper()}")


async def cmd_update(client, args):
    body = {}
    if args.name:
        body["name"] = args.name
    if args.priority:
        body["priority"] = args.priority
    description = body_html(args.desc, args.desc_file, args.format)
    if description:
        body["description_html"] = description
    if not body and not (args.state or args.assignee or args.label):
        raise PlaneError("Nothing to update. Pass --name, --state, --priority, --assignee, --label, --desc or --desc-file.")
    item = await client.work_item(args.key)
    body.update(await resolve_fields(client, item["project"], args, current=item))
    if args.dry_run:
        print_dry_run("PATCH", args.key.upper(), body)
        return
    await client.request("PATCH", client.item_path(item), body=body)
    print(f"updated {args.key.upper()}: {', '.join(body)}")


async def cmd_comment(client, args):
    comment = body_html(args.text, args.file, args.format)
    if not comment:
        raise PlaneError("Pass the comment text or --file.")
    body = {"comment_html": comment}
    if args.dry_run:
        print_dry_run("POST comment", args.key.upper(), body)
        return
    item = await client.work_item(args.key)
    await client.request("POST", client.item_path(item, "comments/"), body=body)
    print(f"commented on {args.key.upper()}")


async def cmd_page(client, args):
    body = {"name": args.name}
    content = body_html(None, args.file, args.format)
    if content:
        body["description_html"] = content
    if args.dry_run and not client.api_key:
        # No key: still render the body offline so the HTML can be checked.
        print_dry_run("POST", f"project {args.project} page", body)
        return
    proj = await client.project(args.project)
    if args.dry_run:
        print_dry_run("POST", f"project {proj['identifier']} page", body)
        return
    page = await client.request("POST", client.ws(f"projects/{proj['id']}/pages/"), body=body)
    print(f"created page: {page['name']}")
    print(client.page_url(proj["id"], page["id"]))


async def cmd_pages(client, args):
    # pages is a read command except for the change flags, so it checks
    # --write itself. Only one change flag per call.
    flags = {
        "--delete": args.delete,
        "--archive": args.archive,
        "--unarchive": args.unarchive,
        "--public": args.public,
        "--private": args.private,
    }
    chosen = [name for name, on in flags.items() if on]
    if len(chosen) > 1:
        raise PlaneError(f"Pass only one of {', '.join(flags)}.")
    action = chosen[0] if chosen else None
    if action and not args.write and not args.dry_run:
        raise PlaneError(f"'{action}' changes Plane data. Re-run with --write, or use --dry-run to preview it.")
    if action and not args.page:
        raise PlaneError(f"Give the page name or id to change: pages PROJECT \"name\" {action}")
    if args.page and args.search:
        raise PlaneError("Pass a page name or --search, not both.")
    proj = await client.project(args.project)
    pages = await client.all_pages(client.ws(f"projects/{proj['id']}/pages/"))
    if not args.page:
        if args.search:
            needle = args.search.lower()
            pages = [p for p in pages if needle in (p.get("name") or "").lower()]
        rows = [
            {
                "name": p.get("name", ""),
                "updated": short_time(p.get("updated_at")),
                "id": p["id"],
                "url": client.page_url(proj["id"], p["id"]),
            }
            for p in pages
        ]
        emit(args, pages, rows, ["name", "updated", "id", "url"])
        return
    exact = [p for p in pages if (p.get("name") or "").lower() == args.page.lower() or p["id"] == args.page]
    if not exact and re.fullmatch(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}", args.page):
        # A UUID not in the list still gets a try: archived pages may not
        # be listed, so --unarchive has to work off-list.
        exact = [{"id": args.page, "name": args.page}]
    if not exact:
        raise PlaneError(f"No page '{args.page}' in {proj['identifier']}. Run 'pages {proj['identifier']}' to list them.")
    if len(exact) > 1:
        ids = ", ".join(p["id"] for p in exact)
        raise PlaneError(f"Several pages named '{args.page}'. Pick one by id: {ids}")
    found = exact[0]
    if action:
        calls = {
            "--delete": ("DELETE", "", None, "deleted"),
            "--archive": ("POST", "archive/", None, "archived"),
            # v1 API: archive is POST archive/, unarchive is DELETE archive/.
            "--unarchive": ("DELETE", "archive/", None, "unarchived"),
            "--public": ("PATCH", "", {"access": 0}, "made public"),
            "--private": ("PATCH", "", {"access": 1}, "made private"),
        }
        method, suffix, body, verb = calls[action]
        if args.dry_run:
            print_dry_run(method, f"project {proj['identifier']} page {found['id']}", body)
            return
        await client.request(method, client.ws(f"projects/{proj['id']}/pages/{found['id']}/{suffix}"), body=body)
        print(f"{verb} page: {found.get('name') or found['id']}")
        return
    page = await client.request("GET", client.ws(f"projects/{proj['id']}/pages/{found['id']}/"))
    if args.json:
        emit(args, page)
        return
    print(f"{page['name']}\n")
    print_fields(
        [
            ("url", client.page_url(proj["id"], page["id"])),
            ("updated", short_time(page.get("updated_at"))),
            ("id", page["id"]),
        ]
    )
    text = html_to_text(page.get("description_html"))
    if text:
        print("\n" + text)


async def cmd_search(client, args):
    data = []
    for hit in await client.search(args.query, args.limit):
        key = f"{hit.get('project__identifier', '?')}-{hit.get('sequence_id', '?')}"
        url = client.browse_url(key) if hit.get("project__identifier") else None
        data.append({**hit, "key": key, "url": url})
    rows = [{"key": r["key"], "name": r.get("name", ""), "url": r["url"] or ""} for r in data]
    emit(args, data, rows, ["key", "name", "url"])


# --- argument parsing --------------------------------------------------


def add_people_options(parser):
    parser.add_argument(
        "--assignee", action="append", metavar="WHO", help="'me', an email, a display name or a member id; repeatable"
    )
    parser.add_argument("--label", action="append", metavar="NAME", help="label name; repeatable")


def add_text_options(parser, inline, file, what):
    """Shared flags for commands that send rich text to Plane."""
    if inline:
        parser.add_argument(inline, dest="desc", help=f"{what} as inline text")
    parser.add_argument(file, dest=file.lstrip("-").replace("-", "_"), metavar="PATH", help=f"read the {what} from a file ('-' = stdin)")
    parser.add_argument(
        "--format",
        choices=FORMATS,
        default="auto",
        help="how to read the text: auto (by file extension: .md = markdown, .html = html, else text), text, markdown or html",
    )
    parser.add_argument("--dry-run", action="store_true", help="print the request body instead of sending it")


def add_write_option(parser):
    """--write is also accepted after the command name. SUPPRESS keeps a
    --write given before the command from being reset to False here."""
    parser.add_argument(
        "--write", action="store_true", default=argparse.SUPPRESS, help="allow this command to change Plane data"
    )


def add_config_options(parser, suppress=False):
    """Instance and auth flags are also accepted after the command name."""
    kwargs = {"default": argparse.SUPPRESS} if suppress else {}
    parser.add_argument("--url", metavar="URL", help="Plane instance URL (overrides PLANE_URL)", **kwargs)
    parser.add_argument("--workspace", metavar="SLUG", help="Plane workspace slug (overrides PLANE_WORKSPACE)", **kwargs)
    parser.add_argument(
        "--api-key", metavar="KEY", help="Plane API key (overrides PLANE_API_KEY; may stay in shell history)", **kwargs
    )
    parser.add_argument(
        "--api-key-file", metavar="PATH", help="read the Plane API key from PATH (overrides PLANE_API_KEY_FILE)", **kwargs
    )


def build_parser():
    parser = argparse.ArgumentParser(description="CLI for a Plane workspace.")
    parser.add_argument("--json", action="store_true", help="print raw JSON")
    parser.add_argument("--write", action="store_true", help="allow commands that change Plane data (create, update, comment, link, page)")
    parser.add_argument(
        "--concurrency", type=int, default=8, metavar="N", help="requests in flight at once (default 8; Plane allows 60/minute)"
    )
    add_config_options(parser)
    sub = parser.add_subparsers(dest="command", required=True)

    def add_command(name, **kwargs):
        command = sub.add_parser(name, **kwargs)
        add_config_options(command, suppress=True)
        return command

    add_command("me", help="who am I").set_defaults(func=cmd_me)
    add_command("projects", help="list projects").set_defaults(func=cmd_projects)
    add_command("members", help="list workspace members").set_defaults(func=cmd_members)

    p = add_command("labels", help="list labels of a project")
    p.add_argument("project", help="project identifier, e.g. ABC")
    p.set_defaults(func=cmd_labels)

    p = add_command("states", help="list states of a project")
    p.add_argument("project", help="project identifier, e.g. ABC")
    p.set_defaults(func=cmd_states)

    p = add_command("items", help="list work items in a project")
    p.add_argument("project")
    p.add_argument("--state", help="filter by state name")
    p.add_argument("--priority", choices=PRIORITIES)
    p.add_argument("--assignee", action="append", metavar="WHO", help="'me', an email, a display name or a member id")
    p.add_argument("--limit", type=int, default=200, help="max items to show after filtering (default 200, 0 = all)")
    p.set_defaults(func=cmd_items)

    p = add_command("export", help="export work items as JSON, with filters")
    p.add_argument("projects", nargs="*", metavar="PROJECT", help="project identifiers (default: all projects)")
    p.add_argument("--assignee", action="append", metavar="WHO", help="'me', an email, a display name or a member id; repeatable")
    p.add_argument("--state", action="append", metavar="NAME", help="state name; repeatable")
    p.add_argument("--priority", action="append", choices=PRIORITIES, help="repeatable")
    p.add_argument("--open", action="store_true", help="skip items in a completed or cancelled state")
    p.add_argument("--with-description", action="store_true", help="include description_html (slower, bigger file)")
    p.add_argument("--out", metavar="PATH", help="write to a file instead of stdout")
    p.set_defaults(func=cmd_export)

    p = add_command("show", help="show one work item")
    p.add_argument("key", help="e.g. ABC-123")
    p.add_argument("--comments", action="store_true")
    p.set_defaults(func=cmd_show)

    p = add_command("create", help="create a work item")
    p.add_argument("project")
    p.add_argument("name", nargs="?", help="title (not needed with --from-ticket)")
    p.add_argument(
        "--from-ticket", metavar="PATH", help="markdown ticket: title from its '**Summary:**' line, the rest is the description"
    )
    add_text_options(p, inline="--desc", file="--desc-file", what="description")
    p.add_argument("--state")
    p.add_argument("--priority", choices=PRIORITIES)
    add_people_options(p)
    p.add_argument("--force", action="store_true", help="create even when similar titles exist")
    add_write_option(p)
    p.set_defaults(func=cmd_create)

    p = add_command("update", help="update a work item")
    p.add_argument("key")
    p.add_argument("--name")
    add_text_options(p, inline="--desc", file="--desc-file", what="description (replaces the old one)")
    p.add_argument("--state")
    p.add_argument("--priority", choices=PRIORITIES)
    add_people_options(p)
    p.add_argument("--replace", action="store_true", help="replace assignees/labels instead of adding to them")
    add_write_option(p)
    p.set_defaults(func=cmd_update)

    p = add_command("link", help="attach a URL (PR, commit, doc) to a work item")
    p.add_argument("key")
    p.add_argument("url")
    p.add_argument("--title", help="text shown for the link")
    add_write_option(p)
    p.set_defaults(func=cmd_link)

    p = add_command("comment", help="add a comment")
    p.add_argument("key")
    p.add_argument("text", nargs="?", help="comment text (or use --file)")
    add_text_options(p, inline=None, file="--file", what="comment")
    add_write_option(p)
    p.set_defaults(func=cmd_comment)

    p = add_command("page", help="create a wiki page in a project")
    p.add_argument("project")
    p.add_argument("name", help="page title")
    add_text_options(p, inline=None, file="--file", what="page content")
    add_write_option(p)
    p.set_defaults(func=cmd_page)

    p = add_command("pages", help="list wiki pages of a project; give a name or id to show one")
    p.add_argument("project")
    p.add_argument("page", nargs="?", help="page name or id to show; omit to list all")
    p.add_argument("--search", metavar="TEXT", help="list only pages whose name contains this text")
    p.add_argument("--delete", action="store_true", help="delete the named page (needs --write)")
    p.add_argument("--archive", action="store_true", help="archive the named page (needs --write)")
    p.add_argument("--unarchive", action="store_true", help="unarchive the named page (needs --write)")
    p.add_argument("--public", action="store_true", help="make the named page public (needs --write)")
    p.add_argument("--private", action="store_true", help="make the named page private (needs --write)")
    p.add_argument("--dry-run", action="store_true", help="print the request instead of sending it")
    add_write_option(p)
    p.set_defaults(func=cmd_pages)

    p = add_command("search", help="search work items across the workspace")
    p.add_argument("query")
    p.add_argument("--limit", type=int, default=20)
    p.set_defaults(func=cmd_search)

    return parser


def read_api_key_file(path):
    """Read an API key file, returning None when it does not exist."""
    path = os.path.expanduser(path)
    try:
        with open(path, encoding="utf-8") as handle:
            return handle.read().strip() or None
    except FileNotFoundError:
        return None
    except OSError as err:
        raise PlaneError(f"Cannot read API key file {path}: {err.strerror}") from None


def load_api_key(args):
    """Key flags win over the environment; a direct key wins over a key file."""
    if args.api_key and args.api_key.strip():
        return args.api_key.strip()
    if args.api_key_file:
        return read_api_key_file(args.api_key_file)
    key = os.environ.get("PLANE_API_KEY")
    if key and key.strip():
        return key.strip()
    return read_api_key_file(os.environ.get("PLANE_API_KEY_FILE", "~/.config/plane/api_key"))


def load_instance_config(args):
    """Read the required Plane instance settings; flags override the environment."""
    base_url = (args.url or os.environ.get("PLANE_URL", "")).strip()
    workspace = (args.workspace or os.environ.get("PLANE_WORKSPACE", "")).strip()
    missing = []
    if not base_url:
        missing.append("--url or PLANE_URL")
    if not workspace:
        missing.append("--workspace or PLANE_WORKSPACE")
    if missing:
        raise PlaneError(f"Set {' and '.join(missing)} to choose the Plane instance and workspace.")
    return base_url, workspace


def check_write_allowed(args):
    """Refuse a write command up front, before any request, unless --write
    (or --dry-run, which only previews) was given."""
    if args.command in WRITE_COMMANDS and not args.write and not getattr(args, "dry_run", False):
        raise PlaneError(f"'{args.command}' changes Plane data. Re-run with --write, or use --dry-run to preview it.")


async def run(args):
    check_write_allowed(args)
    base_url, workspace = load_instance_config(args)
    client = PlaneClient(
        base_url=base_url,
        workspace=workspace,
        api_key=load_api_key(args),
        concurrency=args.concurrency,
        allow_writes=args.write,
    )
    await args.func(client, args)


def main(argv=None):
    args = build_parser().parse_args(argv)
    try:
        asyncio.run(run(args))
    except PlaneError as err:
        print(f"error: {err}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
    return 0


if __name__ == "__main__":
    sys.exit(main())
