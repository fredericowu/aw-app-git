"""``github_maintenance`` — the scan layer for the GitHub Maintenance Plan
(Architect design, Kanban card 4185bf3b-9510-81fc, this module's own slice
4185bf3b-9510-8121).

Two sweeps over the SAME repo universe, cached via ``ctx.watchdog`` like
:class:`github_prs.PrWatchdog`, but discovered differently:

* **PR attention sweep** — owner-scoped two-phase ``gh`` sweep, the same
  shape ``aw-app-agents-platform-runners/agents_platform_runners_app/
  pr_scan.py`` already proved (Phase A: one ``gh search prs --owner <o>
  --state open`` per distinct owner; Phase B: ``gh pr view`` enrichment only
  for non-draft, non-backed-off candidates). Logic is **ported, not
  imported** — this app cannot depend on a sibling repo's package — and
  ``classify_pr`` (:mod:`github_prs`) is reused as-is for badges.
* **Failing-workflow sweep** — per repo, the latest workflow runs on the
  *default* branch; a workflow is flagged when its most recent COMPLETED
  run concluded ``failure``. This is the genuinely new capability (no open
  PR to anchor a failure on, e.g. a broken scheduled/release workflow).

**Why owner-scoped discovery, not ``PrWatchdog``'s ``@me``-authored
search:** ``PrWatchdog`` only ever sees PRs authored by, or review-requested
of, the signed-in account — exactly right for a personal dashboard, wrong
for maintenance (misses Dependabot/external contributor PRs). The repo
universe here is :func:`uncommitted_watchdog.discover_repos` — which checks
the root aw-workspace checkout FIRST, then every ``repos/*`` child — fixing
by construction the blind spot ``pr_scan.py`` has for its own repo (it only
ever scans ``/opt/aw-workspace/repos/*``, so a PR on ``fredericowu/
aw-workspace`` itself is invisible to it).

**Per-PR surfaced-stamp back-off**, a stricter sibling of ``pr_scan.py``'s
``backoff_state``: once a PR is included in the attention list ("surfaced"),
it is not surfaced again until either its ``updatedAt`` moves, or a 48h
ceiling passes — ``pr_scan``'s own back-off has no ceiling (a PR can stay
backed off indefinitely once viewed), which is wrong here: this sweep feeds
a periodic Manager tick that would otherwise never re-learn about a PR that
deteriorated without a fresh ``updatedAt`` (e.g. a branch-protection change).
Accepted gap, same as the design doc: a PR that deteriorates with no
``updatedAt`` move waits out the full 48h.

**Error/truncation reporting is explicit, never a silent empty** — the same
rule ``pr_scan.py``'s own
``test_scan_cloned_repos_carries_a_missing_repos_dir_as_an_error_not_a_clean_empty``
enforces: an unreadable ``repos/`` dir, a failed ``gh`` call, or a repo whose
default branch can't be resolved all land in this module's own ``errors``
list rather than disappearing into a clean-looking zero.

This module is scan + cache ONLY — no REST route, no Telegram pings. The
next slice reads :meth:`MaintenanceWatchdog.get_cached` to build the gate.
"""
from __future__ import annotations

import asyncio
import contextlib
import datetime as dt
import fcntl
import json
import math
import logging
import os
import re
import subprocess
import tempfile
import time
from typing import Any, Awaitable, Callable

from . import github_prs, uncommitted_watchdog

log = logging.getLogger("aw_apps.git.github_maintenance")

GH_TIMEOUT_S = 30
GH_MAX_CONCURRENCY = 8

DEFAULT_STALL_HOURS = 24.0
SURFACE_BACKOFF_CEILING_HOURS = 48.0
DEFAULT_POLL_INTERVAL_S = 1800.0  # ~30min

ATTENTION_BADGES = {"tests-failed", "ready-to-merge", "needs-review"}

#: Workflow-state labels that mean "an agent is mid-fix". On a PR whose CI is
#: green and that has been idle for ``STALE_LABEL_IDLE_HOURS`` they are stale:
#: nobody is working, nothing is merging it, and the badge alone may not
#: surface it (e.g. ``open`` while a late advisory check settles).
STALE_DEVTEAM_LABELS = frozenset({"devteam:awaiting-fixes", "devteam:fix-cycle"})
STALE_LABEL_IDLE_HOURS = 1.0

#: A Dev Team PR (any of these label prefixes) open and untouched this long has
#: no agent acting on it, whatever the reason (blocked on a review, a dead run, a
#: verdict nobody routed). ``updatedAt`` moves on every push, label and comment,
#: so it is the gate's proxy for "someone is working on it".
DEVTEAM_PR_LABEL_PREFIXES = ("devteam:", "review-count:", "aw-agent:", "aw-run:")
IDLE_OPEN_MINUTES = float(os.environ.get("AW_GIT_IDLE_OPEN_MINUTES") or 10)

SEARCH_FIELDS = "number,repository,title,url,updatedAt,isDraft,createdAt,author,authorAssociation,labels"
VIEW_FIELDS = "statusCheckRollup,reviewDecision,mergeable,isDraft,updatedAt,headRefName"

# Same reasoning as pr_scan.py's own SEARCH_LIMIT (code-review finding, PR
# #41): `gh search prs` defaults to 30 best-match results, not updatedAt —
# sorting oldest-updated-first + a high limit means a cut-off PR is, by
# construction, one of the LEAST stale ones in the owner's queue.
SEARCH_LIMIT = 1000

RUNS_PER_PAGE = 10

STORE_REL = "data/git/github_maintenance_surfaced.json"
# Cross-worker snapshot of the last completed scan (card 41e5bf3b): only the
# watchdog-leader worker ever ticks, so a cold sibling worker adopts this file
# instead of answering warming_up (which the dag gate read as "no work").
CACHE_REL = "data/git/github_maintenance_cache.json"
# A snapshot older than this is not trusted (leader dead / scan broken).
SHARED_CACHE_MAX_AGE_S = 3 * 3600.0

_SSH_RE = re.compile(r"^git@github\.com:(?P<owner>[^/]+)/(?P<repo>[^/]+?)(?:\.git)?/?$")
_SSH_URL_RE = re.compile(r"^ssh://git@github\.com/(?P<owner>[^/]+)/(?P<repo>[^/]+?)(?:\.git)?/?$")
_HTTPS_RE = re.compile(r"^https://(?:[^@/]+@)?github\.com/(?P<owner>[^/]+)/(?P<repo>[^/]+?)(?:\.git)?/?$")


GhRunner = Callable[[list], Awaitable["tuple[int, str, str]"]]
"""``async (argv_after_gh) -> (returncode, stdout, stderr)``. Never raises —
a missing binary or a timeout comes back as a non-zero code with the detail
in ``stderr``. Injectable so tests never shell out to a real ``gh``."""


async def default_gh_runner(args: list) -> "tuple[int, str, str]":
    try:
        proc = await asyncio.create_subprocess_exec(
            "gh", *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    except FileNotFoundError:
        return 127, "", "gh: command not found"
    try:
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=GH_TIMEOUT_S)
    except asyncio.TimeoutError:
        proc.kill()
        await proc.wait()
        return 124, "", f"gh {' '.join(args)} timed out after {GH_TIMEOUT_S}s"
    except asyncio.CancelledError:
        # A caller's deadline cancelled us mid-flight: do not orphan the child.
        try:
            proc.kill()
            await proc.wait()
        except ProcessLookupError:
            pass
        raise
    return (proc.returncode or 0), stdout.decode(errors="replace"), stderr.decode(errors="replace")


def _parse_iso_datetime(value: "str | None") -> "float | None":
    """Epoch seconds, or ``None`` for anything that doesn't parse — a
    date-only value (``fromisoformat`` happily accepts one as midnight) must
    never be mistaken for a fresh timestamp, so a missing time component is
    rejected rather than silently defaulted. Copied from
    ``agents_platform_runners_app/deploy_reconcile.py`` — same reasoning,
    different repo, no cross-repo import."""
    if not value:
        return None
    text = value.strip()
    if "T" not in text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = dt.datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.timezone.utc)
    return parsed.timestamp()


def _git_remote_url(repo_path: str) -> "str | None":
    try:
        out = subprocess.run(["git", "remote", "get-url", "origin"], cwd=repo_path,
                             capture_output=True, text=True, timeout=10, check=False)
    except Exception:
        return None
    if out.returncode != 0:
        return None
    return out.stdout.strip() or None


async def _bounded_gather(items: list, worker, *, concurrency: int) -> list:
    sem = asyncio.Semaphore(max(1, concurrency))

    async def _one(item):
        async with sem:
            return await worker(item)

    return await asyncio.gather(*(_one(item) for item in items))


# ── repo discovery (owner/repo mapping over discover_repos()) ───────────

def parse_github_remote(url: str) -> "tuple[str, str] | None":
    """``(owner, repo)`` for a github.com ssh or https remote, ``None`` for
    anything else. Ported from pr_scan.py's function of the same name."""
    text = (url or "").strip()
    if not text:
        return None
    for pattern in (_SSH_RE, _SSH_URL_RE, _HTTPS_RE):
        m = pattern.match(text)
        if m:
            return m.group("owner"), m.group("repo")
    return None


def map_cloned_repos(remotes: dict) -> dict:
    """Pure. ``remotes`` is ``{dirname: origin_url_or_None}``. Dedups by
    ``(owner, repo)``; anything that didn't map to a GitHub ``owner/repo``
    is reported in ``unmapped`` rather than silently dropped. Ported from
    pr_scan.py's function of the same name."""
    repos: list = []
    seen: set = set()
    unmapped: list = []
    for dirname in sorted(remotes):
        url = remotes[dirname]
        parsed = parse_github_remote(url) if url else None
        if parsed is None:
            unmapped.append(dirname)
            continue
        owner, repo = parsed
        if (owner, repo) in seen:
            continue
        seen.add((owner, repo))
        repos.append({"owner": owner, "repo": repo, "path": dirname})
    owners = sorted({r["owner"] for r in repos})
    return {"repos": repos, "owners": owners, "unmapped": unmapped}


def discover_github_repos(*, base_dir: "str | None" = None,
                          git_remote_url: "Callable[[str], str | None]" = _git_remote_url) -> dict:
    """Maps :func:`uncommitted_watchdog.discover_repos`'s repo list — the
    root aw-workspace checkout first, then every ``repos/*`` child — to
    GitHub ``owner/repo`` via each repo's ``origin`` remote. Mapped entries
    carry their local checkout path as ``local_path`` (needed to resolve the
    default branch for the failing-workflow sweep).

    A ``repos/`` dir that EXISTS but can't be listed (permission denied) is
    carried forward as ``error`` rather than collapsing into a clean-looking
    empty scan — the same precedent pr_scan.py's
    ``test_scan_cloned_repos_carries_a_missing_repos_dir_as_an_error_not_a_clean_empty``
    enforces for its own repo-enumeration step. A ``repos/`` dir that simply
    doesn't exist at all is NOT an error here — ``discover_repos`` itself
    treats that as "legitimately zero repos cloned yet" (it guards with
    ``os.path.isdir`` first), and this function defers to that. Code-review
    finding: ``discover_repos`` does its own unguarded ``os.listdir`` once
    that ``isdir`` check passes, so the permission-denied case must be
    caught around THIS call, not via a separate pre-check that only
    duplicates (and never prevents) the real raise site.
    """
    base_dir = base_dir or uncommitted_watchdog.workspace_root()
    repos_dir = os.path.join(base_dir, "repos")
    error = None
    try:
        entries = uncommitted_watchdog.discover_repos(base_dir)
    except OSError as exc:
        error = f"{repos_dir} unreadable: {exc}"
        entries = []
        if os.path.isdir(os.path.join(base_dir, ".git")):
            entries.append((os.path.basename(os.path.normpath(base_dir)), base_dir))

    remotes: dict = {}
    paths: dict = {}
    for name, path in entries:
        remotes[name] = git_remote_url(path)
        paths[name] = path

    mapped = map_cloned_repos(remotes)
    for repo in mapped["repos"]:
        repo["local_path"] = paths.get(repo["path"])
    mapped["scanned"] = len(entries)
    if error:
        mapped["error"] = error
    return mapped


def filter_prs_to_cloned_repos(prs: list, cloned_full_names: "set[str]") -> list:
    """Pure. Keeps only PRs whose ``repository.nameWithOwner`` is in the
    discovered repo set — the Phase A result is one owner-wide search, so
    this narrows it back down to repos actually checked out here."""
    out = []
    for pr in prs:
        full_name = ((pr.get("repository") or {}).get("nameWithOwner") or "")
        if full_name in cloned_full_names:
            out.append(pr)
    return out


# ── repo-scope resolution (settings-page watchlist, card 4185bf3b-9510-8147) ─

def resolve_repo_scope(scope: "dict | None", discovered: dict) -> dict:
    """Pure. Resolves the settings-page repo-scope setting (``{"mode":
    "all"|"cloned"|"list", "list": [...]}``) against what
    :func:`discover_github_repos` found, into the shape both sweeps
    consume: ``{"mode", "owners", "full_names", "repos", "error"}`` —
    ``owners`` for Phase A's owner-scoped search, ``full_names`` for the PR
    attention filter, ``repos`` for the failing-workflow sweep.

    Unset, or an unrecognized mode, fails open to ``"all"`` — BYTE-IDENTICAL
    to the pre-scope pipeline, so a workspace that never configured this
    setting keeps scanning exactly what it always has.

    ``"all"`` and ``"cloned"`` are deliberately identical today: the
    attention filter already clamps Phase A's owner-wide search down to the
    discovered universe, so there is no wider "every repo the owners have
    on GitHub" universe to fall back to (Architect design §0/§1). Both use
    the full discovered universe as-is.

    ``"list"`` replaces the universe with exactly the configured
    ``owner/repo`` entries: Phase A only searches the owners actually
    present in the list (the real rate-limit/junk win over owner-wide
    search), the attention filter keeps only those full names, and the
    workflow sweep iterates the list — an entry that matches a discovered
    repo keeps its ``local_path`` (so :func:`scan_repo_failing_workflows`
    resolves the default branch locally); an entry that doesn't gets
    ``local_path: None`` (that function's remote ``gh api`` fallback
    handles it). An empty list is reported in ``error`` rather than
    silently scanning nothing with no explanation."""
    discovered_repos = discovered.get("repos") or []
    by_full_name = {f"{r['owner']}/{r['repo']}": r for r in discovered_repos}

    mode = (scope or {}).get("mode")
    if mode not in ("all", "cloned", "list"):
        mode = "all"

    if mode in ("all", "cloned"):
        return {
            "mode": mode,
            "owners": list(discovered.get("owners") or []),
            "full_names": set(by_full_name),
            "repos": discovered_repos,
            "error": None,
        }

    entries = [str(e).strip() for e in ((scope or {}).get("list") or []) if str(e).strip()]
    if not entries:
        return {"mode": "list", "owners": [], "full_names": set(), "repos": [],
                "error": "watchlist mode with an empty list"}

    repos: list = []
    owners: set = set()
    full_names: set = set()
    for entry in entries:
        if "/" not in entry:
            continue
        owner, repo_name = entry.split("/", 1)
        if not owner or not repo_name:
            continue
        full_name = f"{owner}/{repo_name}"
        if full_name in full_names:
            continue  # a duplicate list entry must not double-scan the repo
        full_names.add(full_name)
        owners.add(owner)
        existing = by_full_name.get(full_name)
        repos.append(existing if existing is not None
                     else {"owner": owner, "repo": repo_name, "local_path": None})

    return {"mode": "list", "owners": sorted(owners), "full_names": full_names,
           "repos": repos, "error": None}


# ── gh calls (PR sweep) ──────────────────────────────────────────────────

async def search_open_prs_for_owner(owner: str, gh_runner: GhRunner) -> "tuple[list | None, str | None]":
    code, out, err = await gh_runner(["search", "prs", "--owner", owner, "--state", "open",
                                      "--sort", "updated", "--order", "asc",
                                      "--limit", str(SEARCH_LIMIT), "--json", SEARCH_FIELDS])
    if code != 0:
        return None, (err or out or f"gh search prs --owner {owner} exited {code}").strip()
    try:
        rows = json.loads(out or "[]")
    except ValueError as exc:
        return None, f"malformed gh search prs output: {exc}"
    return (rows if isinstance(rows, list) else []), None


async def view_pr(url: str, gh_runner: GhRunner) -> "tuple[dict | None, str | None]":
    code, out, err = await gh_runner(["pr", "view", url, "--json", VIEW_FIELDS])
    if code != 0:
        return None, (err or out or f"gh pr view {url} exited {code}").strip()
    try:
        row = json.loads(out or "{}")
    except ValueError as exc:
        return None, f"malformed gh pr view output: {exc}"
    return (row if isinstance(row, dict) else {}), None


# ── surfaced-stamp back-off store ────────────────────────────────────────

def default_store_path() -> str:
    home = os.environ.get("AW_WORKSPACE_HOME") or os.path.expanduser("~/.aw-workspace")
    return os.path.join(home, STORE_REL)


def _boot_id() -> str:
    try:
        with open("/proc/sys/kernel/random/boot_id", encoding="utf-8") as fh:
            return fh.read().strip()
    except OSError:
        return ""


def _snapshot_age(snap_or_cache: dict) -> float:
    """Age in seconds. Same boot + monotonic order stamp -> monotonic age
    (immune to wall-clock steps); otherwise wall-clock age."""
    order = snap_or_cache.get("order")
    if order is not None and snap_or_cache.get("boot_id") == _boot_id():
        return time.monotonic() - float(order)
    return time.time() - float(snap_or_cache.get("last_poll") or 0)


def default_cache_path() -> str:
    home = os.environ.get("AW_WORKSPACE_HOME") or os.path.expanduser("~/.aw-workspace")
    return os.path.join(home, CACHE_REL)


def load_surfaced_store(path: str) -> dict:
    """Fails OPEN on a missing or corrupt file — one wasted re-surface beats
    a PR permanently stranded by a read that can't be trusted."""
    try:
        with open(path, "r", encoding="utf-8") as fh:
            data = json.load(fh)
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def save_surfaced_store(path: str, store: dict) -> None:
    """Atomic write (tmp file in the same dir + ``os.replace``) so a crash
    mid-write never leaves a half-written file for the next read to choke on."""
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(dir=directory, prefix=".github_maintenance_surfaced-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(store, fh)
        os.replace(tmp_path, path)
    except Exception:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


PING_STATE_REL = "data/git/github_maintenance_state.json"

DEFAULT_PING_SUMMARY_INTERVAL_HOURS = 24.0


def default_ping_state_path() -> str:
    """A SEPARATE file from :func:`default_store_path` above: that one is
    the scan's own surfaced-PR back-off store; this one belongs to the gate
    route's ``ping=true`` handler (next slice) — the SET/CLEAR state for
    failing-flow instant notifications plus the daily-summary stamp. Same
    ``AW_WORKSPACE_HOME`` root, different concern, different lifetime."""
    home = os.environ.get("AW_WORKSPACE_HOME") or os.path.expanduser("~/.aw-workspace")
    return os.path.join(home, PING_STATE_REL)


def flow_key(flow: dict) -> str:
    return f"{flow.get('repo')}:{flow.get('workflow')}"


@contextlib.contextmanager
def locked_store(path: str):
    """Advisory, CROSS-PROCESS lock (``fcntl.flock``, the same primitive
    the core server uses for its own leader lease — ``src/api/app.py``)
    serializing a load → decide → write cycle against ``path``. Held for
    load through write, never for the caller's own post-decision notify
    (card 4185bf3b-9510-816d — a lock spanning a blocking notify call
    serialized every concurrent ``ping=true`` caller behind it until the
    HTTP client's own timeout tripped). A lock around only load/save would
    still let two concurrent callers each independently decide the same
    flow is a "new failure" (both read the same prior state before either
    writes) and both fire a notification for it — the write must stay
    inside this lock for that reason, even though notify no longer does."""
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    with open(path + ".lock", "a+") as lock_fh:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)


def plan_maintenance_pings(failing_flows: list, state: dict, now: float, *,
                           summary_interval_hours: float = DEFAULT_PING_SUMMARY_INTERVAL_HOURS) -> dict:
    """Pure — no ``ctx.notify``, no file I/O — so the SET/CLEAR/daily-summary
    decision is testable on its own. The caller (the gate route's
    ``ping=true`` handler, the only place with a real ``ctx``) fires the
    notifications this plans and persists the returned ``state``.

    Two independent rules (Architect design, parent card 4185bf3b-9510-81fc,
    section 5):

    * **Instant, per flow**: a failing-flow key (:func:`flow_key`) not
      already in ``state["failing"]`` is a NEW failure — reported in
      ``new_failures`` for notification, and recorded (``first_seen_at``)
      in the returned state. A key already present does NOT re-notify (an
      ongoing failure isn't news). A key that WAS present but is no longer
      in ``failing_flows`` is CLEARed from the returned state with no
      notification of its own — that clear is what lets the SAME key
      notify again the next time it fails (gated strictly on this
      SET/CLEAR transition, not on the raw failing/not-failing state).
    * **Daily summary**: at most once per ``summary_interval_hours``, and
      only when ``failing_flows`` is non-empty — stamped via
      ``last_summary_at`` in the same state dict.
    """
    current = {flow_key(f): f for f in failing_flows}
    prior_failing = dict(state.get("failing") or {})

    new_failures = [f for key, f in current.items() if key not in prior_failing]

    next_failing = {key: prior_failing[key] for key in prior_failing if key in current}
    for key, f in current.items():
        if key not in next_failing:
            next_failing[key] = {"first_seen_at": now}

    last_summary_at = state.get("last_summary_at")
    summary_due = bool(failing_flows) and (
        last_summary_at is None
        or (now - last_summary_at) >= summary_interval_hours * 3600.0
    )

    return {
        "new_failures": new_failures,
        "summary_due": summary_due,
        "state": {
            "failing": next_failing,
            "last_summary_at": now if summary_due else last_summary_at,
        },
    }


def prune_surfaced_store(store: dict, open_pr_keys: "set[str]", *,
                         searched_owners: "set[str] | None" = None) -> dict:
    """Keys no longer in the open-PR set are dropped, keeping the file
    bounded. A key is only eligible for pruning when its OWN owner was
    actually searched this pass (same code-review finding as pr_scan.py,
    PR #41): pruning unconditionally would delete a back-off stamp the
    moment its owner's search call merely fails or rate-limits."""
    if searched_owners is None:
        return {k: v for k, v in store.items() if k in open_pr_keys}
    return {k: v for k, v in store.items()
           if k in open_pr_keys or k.split("/", 1)[0] not in searched_owners}


def surfaced_backoff_state(current_updated_at: "str | None", stamp: "dict | None", now: float, *,
                           ceiling_hours: float = SURFACE_BACKOFF_CEILING_HOURS) -> str:
    """``"eligible"`` | ``"backed_off"``. Stricter than pr_scan.py's
    ``backoff_state``: eligible again not only when the PR has moved
    (``updatedAt`` strictly newer than the stamp) but also once
    ``ceiling_hours`` has passed since it was surfaced — otherwise a
    periodic maintenance tick would never re-learn about a PR that
    deteriorated without a fresh ``updatedAt``. Fails OPEN on an
    unparseable timestamp on either side, or a stamp missing its own
    ``surfaced_at``."""
    if not stamp:
        return "eligible"
    stamped_updated = stamp.get("updated_at")
    surfaced_at = stamp.get("surfaced_at")
    if not stamped_updated or not current_updated_at or surfaced_at is None:
        return "eligible"
    cur = _parse_iso_datetime(current_updated_at)
    stamped = _parse_iso_datetime(stamped_updated)
    if cur is None or stamped is None:
        return "eligible"
    if cur > stamped:
        return "eligible"
    if (now - surfaced_at) / 3600.0 >= ceiling_hours:
        return "eligible"
    return "backed_off"


AW_RUN_LABEL_PREFIX = "aw-run:"
_AW_RUN_ID_RE = re.compile(
    r"^(?:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}|[0-9a-f]{32})$")


def label_names(labels: Any) -> list:
    """Label names from a ``gh`` ``labels`` field (dicts with ``name``) or a
    plain list of strings."""
    out = []
    for lab in labels or []:
        name = lab.get("name") if isinstance(lab, dict) else lab
        if isinstance(name, str):
            out.append(name)
    return out


def extract_aw_run_id(labels: Any) -> "str | None":
    """The run id of an ``aw-run:<id>`` label (32-hex or dashed uuid, same
    forms as AP-MT's ``_AW_RUN_ID_TRAILER_RE``), else ``None``."""
    for name in label_names(labels):
        if name.startswith(AW_RUN_LABEL_PREFIX):
            candidate = name[len(AW_RUN_LABEL_PREFIX):].strip().lower()
            if _AW_RUN_ID_RE.match(candidate):
                return candidate.replace("-", "")
    return None


DEVTEAM_BRANCH_RE = re.compile(r"^devteam/[0-9a-f]{8}-", re.IGNORECASE)
_CARD_LINE_RE = re.compile(r"^[\s>*_`-]*card[\s*_`]*:(?P<rest>.*)$", re.IGNORECASE | re.MULTILINE)
_CARD_ID_RE = re.compile(r"(?<![0-9a-fA-F])([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}"
                         r"-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}|[0-9a-fA-F]{32})(?![0-9a-fA-F])")


def has_devteam_label(labels: Any) -> bool:
    return any(n.startswith(DEVTEAM_PR_LABEL_PREFIXES) for n in label_names(labels))


def is_devteam_pr(labels: Any, head_ref: "str | None" = None) -> bool:
    """A Dev Team PR: any ``DEVTEAM_PR_LABEL_PREFIXES`` label, or a
    ``devteam/<8hex>-*`` head branch."""
    return has_devteam_label(labels) or bool(DEVTEAM_BRANCH_RE.match(head_ref or ""))


def extract_card_id(body: "str | None") -> str:
    """The Kanban card id from a PR body ``Card:`` line, as a dashed uuid, else
    ``""``. A page URL (``...-<32hex>``) is accepted too."""
    for m in _CARD_LINE_RE.finditer(body or ""):
        ids = _CARD_ID_RE.findall(m.group("rest"))
        if ids:
            raw = ids[-1].lower().replace("-", "")
            return f"{raw[:8]}-{raw[8:12]}-{raw[12:16]}-{raw[16:20]}-{raw[20:]}"
    return ""


def _pr_key(full_name: str, number: Any) -> str:
    return f"{full_name}#{number}"


# ── PR attention sweep ───────────────────────────────────────────────────

def idle_open_devteam_pr(labels: Any, age_min: "float | None",
                         idle_minutes: float = IDLE_OPEN_MINUTES) -> bool:
    """A Dev Team PR untouched for ``idle_minutes``: nothing is acting on it."""
    if age_min is None or age_min < idle_minutes:
        return False
    return any(n.startswith(DEVTEAM_PR_LABEL_PREFIXES) for n in label_names(labels))


def stale_devteam_labels(labels: Any, ci: str, mergeable: "str | None",
                         age_hours: "float | None") -> list:
    """Stale ``devteam:*`` workflow labels on a green, non-conflicting PR that
    has been idle long enough that no agent can be mid-flight. ``[]`` if none."""
    if ci != "passed" or (mergeable or "").upper() == "CONFLICTING":
        return []
    if age_hours is None or age_hours < STALE_LABEL_IDLE_HOURS:
        return []
    return sorted(set(label_names(labels)) & STALE_DEVTEAM_LABELS)


async def filter_open_prs(entries: list, gh_runner: GhRunner, *, budget_s: float = 8.0,
                          concurrency: int = GH_MAX_CONCURRENCY) -> "tuple[list, list]":
    """``(still_open, gone)``: re-verify each entry's PR is OPEN right now. The
    cached scan is up to a poll interval old, so a PR merged/closed since must
    not reach the Manager. Fails OPEN: a PR whose state cannot be read (gh
    error, malformed output, budget exceeded) is kept."""
    gone_keys: set = set()

    async def _one(e: dict) -> None:
        try:
            code, out, _ = await gh_runner(["pr", "view", e["url"], "--json", "state"])
            if code != 0:
                return
            state = str(json.loads(out or "{}").get("state") or "").upper()
        except Exception:
            return
        if state and state != "OPEN":
            gone_keys.add(_pr_key(e.get("repo"), e.get("number")))

    try:
        await asyncio.wait_for(_bounded_gather(entries, _one, concurrency=concurrency),
                               timeout=budget_s)
    except asyncio.TimeoutError:
        pass
    keep = [e for e in entries if _pr_key(e.get("repo"), e.get("number")) not in gone_keys]
    gone = [e for e in entries if _pr_key(e.get("repo"), e.get("number")) in gone_keys]
    return keep, gone


async def scan_pr_attention(*, now: float, gh_runner: GhRunner, cloned_full_names: "set[str]",
                            owners: list, store: dict, stall_hours: float = DEFAULT_STALL_HOURS,
                            concurrency: int = GH_MAX_CONCURRENCY) -> dict:
    """Two-phase sweep: Phase A one owner-scoped ``gh search prs`` call per
    distinct owner, Phase B ``gh pr view`` enrichment only for non-draft,
    not-backed-off survivors. Mutates ``store`` in place (adds a surfaced
    stamp for every PR newly added to ``attention``); the caller decides
    whether to persist it (``dry_run`` is the caller's concern, not this
    function's)."""
    errors: list = []
    searched_owners: set = set()
    truncated_owners: set = set()
    all_prs: list = []

    async def _search(owner: str) -> None:
        rows, error = await search_open_prs_for_owner(owner, gh_runner)
        if error is not None:
            errors.append({"owner": owner, "error": error})
            return
        searched_owners.add(owner)
        if len(rows) >= SEARCH_LIMIT:
            truncated_owners.add(owner)
        all_prs.extend(rows)

    await _bounded_gather(owners, _search, concurrency=concurrency)
    all_prs = filter_prs_to_cloned_repos(all_prs, cloned_full_names)

    open_pr_keys: set = set()
    probe_batch: list = []
    # PRs tagged ``aw-run:<run id>`` are split out BEFORE the draft check and
    # the surfaced back-off: an open draft whose agent went idle is exactly the
    # case the chain-idle nudge exists for, and the nudge has its own ledger.
    aw_run_prs: list = []
    aw_run_probe: list = []

    for pr in all_prs:
        full_name = (pr.get("repository") or {}).get("nameWithOwner") or ""
        key = _pr_key(full_name, pr.get("number"))
        open_pr_keys.add(key)
        run_id = extract_aw_run_id(pr.get("labels"))
        # An untagged Dev Team PR (any devteam label, no usable ``aw-run:`` id) goes
        # through the nudge too, with an empty run_id: AP-MT links it through its card.
        if run_id or has_devteam_label(pr.get("labels")):
            aw_run_prs.append({
                "repo": full_name, "number": pr.get("number"), "url": pr.get("url"),
                "title": pr.get("title"), "run_id": run_id or "", "devteam": True,
                "author": (pr.get("author") or {}).get("login"),
                "author_association": pr.get("authorAssociation") or None,
                "labels": label_names(pr.get("labels")), "is_draft": bool(pr.get("isDraft")),
                "updated_at": pr.get("updatedAt"),
            })
            if not pr.get("isDraft"):
                # Fail-open path: if the nudge cannot run, these go through the
                # ordinary attention filter. Unstamped, no back-off.
                aw_run_probe.append((key, full_name, pr))
            continue
        if pr.get("isDraft"):
            continue
        if surfaced_backoff_state(pr.get("updatedAt"), store.get(key), now) == "backed_off":
            continue
        probe_batch.append((key, full_name, pr))

    attention: list = []
    aw_run_attention: list = []

    async def _probe(item, *, tagged: bool = False) -> None:
        key, full_name, pr = item
        view, error = await view_pr(pr.get("url"), gh_runner)
        if error is not None:
            errors.append({"owner": full_name.split("/", 1)[0] if "/" in full_name else None,
                           "error": f"gh pr view {pr.get('url')} failed: {error}"})
            return
        if view.get("isDraft"):
            return
        if not tagged and DEVTEAM_BRANCH_RE.match(view.get("headRefName") or ""):
            # No devteam label and no aw-run id, but a ``devteam/<8hex>-*`` branch:
            # a Dev Team PR all the same. Move it to the nudge path (not stamped).
            aw_run_prs.append({
                "repo": full_name, "number": pr.get("number"), "url": pr.get("url"),
                "title": pr.get("title"), "run_id": "", "devteam": True,
                "head_ref": view.get("headRefName"),
                "author": (pr.get("author") or {}).get("login"),
                "author_association": pr.get("authorAssociation") or None,
                "labels": label_names(pr.get("labels")), "is_draft": False,
                "updated_at": pr.get("updatedAt"),
            })
            tagged = True
        badge, _ci = github_prs.classify_pr(view)
        updated_at = view.get("updatedAt") or pr.get("updatedAt")
        age_hours = None
        age_min = None
        at = _parse_iso_datetime(updated_at)
        if at is not None:
            age_min = (now - at) / 60.0
            age_hours = round((now - at) / 3600.0, 1)
        stalled = age_hours is not None and age_hours >= stall_hours

        reasons = []
        if badge in ATTENTION_BADGES:
            reasons.append(f"badge:{badge}")
        if stalled:
            reasons.append(f"stalled {age_hours}h (>{stall_hours}h)")
        stale = stale_devteam_labels(pr.get("labels"), _ci, view.get("mergeable"), age_hours)
        if stale:
            reasons.append(f"stale labels on green PR: {', '.join(stale)}")
        if idle_open_devteam_pr(pr.get("labels"), age_min):
            reasons.append(f"idle_open: Dev Team PR open and untouched {round(age_min)}min "
                           f"(>{IDLE_OPEN_MINUTES:g}min), no run acting on it")
        if not reasons:
            return

        entry = {
            "repo": full_name, "number": pr.get("number"), "url": pr.get("url"),
            "title": pr.get("title"), "author": (pr.get("author") or {}).get("login"),
            # As of the last search pass; missing from gh -> None, never a guess.
            "author_association": pr.get("authorAssociation") or None,
            "badge": badge, "updated_at": updated_at, "age_hours": age_hours,
            "attention_reason": "; ".join(reasons),
        }
        if stale:
            entry["stale_labels"] = stale
        if tagged:
            aw_run_attention.append(entry)
            if stale:
                for t in aw_run_prs:
                    if _pr_key(t["repo"], t["number"]) == key:
                        t["stale_labels"] = stale
                        t["badge"] = badge
            return
        attention.append(entry)
        store[key] = {"surfaced_at": now, "updated_at": updated_at}

    async def _probe_tagged(item) -> None:
        await _probe(item, tagged=True)

    await _bounded_gather(probe_batch, _probe, concurrency=concurrency)
    await _bounded_gather(aw_run_probe, _probe_tagged, concurrency=concurrency)

    return {
        "attention": attention,
        "aw_run_prs": aw_run_prs,
        "aw_run_attention": aw_run_attention,
        "errors": errors,
        "searched_owners": searched_owners,
        "open_pr_keys": open_pr_keys,
        "counts": {
            "owners": len(owners), "candidates_considered": len(all_prs),
            "probed": len(probe_batch), "attention": len(attention),
            "aw_run_tagged": len(aw_run_prs),
            "truncated_owners": sorted(truncated_owners),
        },
    }


# ── failing-workflow sweep ───────────────────────────────────────────────

def _latest_completed_run(runs_newest_first: list) -> "dict | None":
    for run in runs_newest_first:
        if (run.get("status") or "").lower() == "completed":
            return run
    return None


def _consecutive_failures(runs_newest_first: list) -> int:
    count = 0
    for run in runs_newest_first:
        if (run.get("status") or "").lower() != "completed":
            continue
        if (run.get("conclusion") or "").lower() == "failure":
            count += 1
        else:
            break
    return count


def analyze_workflow_runs(runs: list) -> dict:
    """Pure. ``runs`` is the raw ``workflow_runs`` list from one ``gh api
    repos/{owner}/{repo}/actions/runs?branch=<default>`` call — may span
    several workflows, grouped here by ``workflow_id``. A workflow is
    failing when its LATEST completed run on this branch concluded
    ``failure``; a workflow with no completed run yet on this branch (every
    run still in progress) is skipped rather than guessed at. Returns
    ``{workflow_id: {workflow, conclusion, latest_run_url,
    consecutive_failures, is_failing}}``."""
    groups: dict = {}
    for run in runs:
        key = run.get("workflow_id") or run.get("name")
        groups.setdefault(key, []).append(run)

    results: dict = {}
    for key, group_runs in groups.items():
        ordered = sorted(group_runs, key=lambda r: r.get("run_number") or 0, reverse=True)
        latest = _latest_completed_run(ordered)
        if latest is None:
            continue
        conclusion = (latest.get("conclusion") or "").lower()
        results[key] = {
            "workflow": latest.get("name") or str(key),
            "conclusion": conclusion,
            "latest_run_url": latest.get("html_url"),
            "consecutive_failures": _consecutive_failures(ordered),
            "is_failing": conclusion == "failure",
        }
    return results


async def list_workflows(owner: str, repo: str, gh_runner: GhRunner) -> "tuple[list | None, str | None, bool]":
    """``(workflows, error, truncated)``. ``truncated`` is honest about
    GitHub's own ``total_count`` vs. what one ``per_page=100`` page actually
    returned — true only for a repo with over 100 workflow files, which
    this sweep doesn't attempt to paginate past."""
    code, out, err = await gh_runner(["api", f"repos/{owner}/{repo}/actions/workflows?per_page=100"])
    if code != 0:
        return None, (err or out or f"gh api exited {code}").strip(), False
    try:
        data = json.loads(out or "{}")
    except ValueError as exc:
        return None, f"malformed gh api output: {exc}", False
    workflows = data.get("workflows") if isinstance(data, dict) else None
    workflows = workflows or []
    truncated = isinstance(data, dict) and (data.get("total_count") or 0) > len(workflows)
    return workflows, None, truncated


async def fetch_workflow_runs(owner: str, repo: str, workflow_id: Any, branch: str,
                              gh_runner: GhRunner, *, per_page: int = RUNS_PER_PAGE) -> "tuple[list | None, str | None]":
    code, out, err = await gh_runner(
        ["api", f"repos/{owner}/{repo}/actions/workflows/{workflow_id}/runs"
                f"?branch={branch}&per_page={per_page}"])
    if code != 0:
        return None, (err or out or f"gh api exited {code}").strip()
    try:
        data = json.loads(out or "{}")
    except ValueError as exc:
        return None, f"malformed gh api output: {exc}"
    runs = data.get("workflow_runs") if isinstance(data, dict) else None
    return (runs or []), None


async def _remote_default_branch(owner: str, repo_name: str,
                                 gh_runner: GhRunner) -> "tuple[str | None, str | None]":
    """Default branch via ``gh api repos/{owner}/{repo}`` — the fallback for
    a ``list``-mode watchlist entry that isn't cloned into this workspace,
    so its workflow sweep doesn't depend on a local checkout existing. A 404
    (renamed/deleted repo) or malformed response lands in ``error``, not a
    silent skip — this is the detection path for a watchlist entry that has
    drifted out from under its stored name (Architect design §7b)."""
    code, out, err = await gh_runner(["api", f"repos/{owner}/{repo_name}"])
    if code != 0:
        return None, (err or out or f"gh api repos/{owner}/{repo_name} exited {code}").strip()
    try:
        data = json.loads(out or "{}")
    except ValueError as exc:
        return None, f"malformed gh api output: {exc}"
    branch = (data.get("default_branch") if isinstance(data, dict) else None) or None
    if not branch:
        return None, f"repos/{owner}/{repo_name}: no default_branch in response"
    return branch, None


async def scan_repo_failing_workflows(repo: dict, gh_runner: GhRunner) -> dict:
    """One repo's slice of the failing-workflow sweep. ``repo`` is one of
    :func:`discover_github_repos`'s mapped entries, or a ``list``-mode
    watchlist entry (``owner``/``repo``/``local_path``, ``local_path`` may
    be ``None`` for a non-cloned watchlist entry). Default branch is
    discovered from the LOCAL checkout when one exists
    (``github_prs.discover_default_branch``, a ``git`` call, not ``gh``);
    otherwise via :func:`_remote_default_branch`. Either way, unresolved is
    reported as an error, never silently skipped.

    One ``gh api`` call per ACTIVE workflow (not one combined call for the
    whole repo) — code-review finding: a single ``.../actions/runs``
    call shares its ``per_page`` window across every workflow triggered on
    the branch, so a low-traffic workflow (e.g. a weekly release workflow —
    exactly the kind this sweep exists to catch) can be pushed out of that
    window entirely by a busy one and go missing with no error at all. Each
    workflow now gets its own dedicated, un-contended window; a per-workflow
    fetch failure is isolated into ``error`` without dropping the OTHER
    workflows' entries, same isolation the PR sweep already has per owner.
    """
    owner, repo_name, local_path = repo["owner"], repo["repo"], repo.get("local_path")
    full_name = f"{owner}/{repo_name}"
    if local_path:
        default_ref = await asyncio.to_thread(github_prs.discover_default_branch, local_path)
        if not default_ref:
            return {"repo": full_name, "error": "could not resolve a default branch", "entries": []}
        branch = default_ref.split("/", 1)[1] if "/" in default_ref else default_ref
    else:
        branch, branch_error = await _remote_default_branch(owner, repo_name, gh_runner)
        if branch_error is not None:
            return {"repo": full_name, "error": f"gh api repos/{owner}/{repo_name} failed: "
                    f"{branch_error}", "entries": []}

    workflows, error, truncated = await list_workflows(owner, repo_name, gh_runner)
    if error is not None:
        return {"repo": full_name, "error": f"gh api workflows failed: {error}", "entries": []}

    entries: list = []
    per_workflow_errors: list = []
    for wf in workflows:
        if (wf.get("state") or "").lower() != "active":
            continue
        runs, run_error = await fetch_workflow_runs(owner, repo_name, wf["id"], branch, gh_runner)
        if run_error is not None:
            per_workflow_errors.append(f"workflow {wf.get('name') or wf['id']}: {run_error}")
            continue
        analyzed = analyze_workflow_runs(runs)
        for v in analyzed.values():
            if v["is_failing"]:
                entries.append({"repo": full_name, "workflow": v["workflow"], "default_branch": branch,
                                "latest_run_url": v["latest_run_url"], "conclusion": v["conclusion"],
                                "consecutive_failures": v["consecutive_failures"]})

    if truncated:
        per_workflow_errors.append(f"over 100 workflows on {full_name} — only the first 100 were scanned")

    return {"repo": full_name, "error": "; ".join(per_workflow_errors) or None, "entries": entries}


# ── the full sweep ────────────────────────────────────────────────────────

async def scan_maintenance(*, now: float, gh_runner: GhRunner = default_gh_runner,
                           base_dir: "str | None" = None,
                           git_remote_url: "Callable[[str], str | None]" = _git_remote_url,
                           stall_hours: float = DEFAULT_STALL_HOURS,
                           concurrency: int = GH_MAX_CONCURRENCY,
                           store_path: "str | None" = None, dry_run: bool = False,
                           scope: "dict | None" = None) -> dict:
    """The full scan: repo discovery, the settings-page repo-scope
    resolution (:func:`resolve_repo_scope` — ``scope=None`` or an unset/
    unknown mode is byte-identical to the pre-scope pipeline), the PR
    attention sweep, the failing-workflow sweep, and the surfaced-stamp
    store write (skipped on ``dry_run``). Returns ``{prs, failing_flows,
    counts, errors, repos_unmapped}`` — the shape the gate route and
    :class:`MaintenanceWatchdog` both read as-is."""
    store_path = store_path or default_store_path()
    discovered = await asyncio.to_thread(discover_github_repos, base_dir=base_dir,
                                         git_remote_url=git_remote_url)
    repos_by_full_name = {f"{r['owner']}/{r['repo']}": r for r in discovered["repos"]}

    errors: list = []
    if discovered.get("error"):
        errors.append({"owner": None, "error": discovered["error"]})

    resolved = resolve_repo_scope(scope, discovered)
    if resolved["error"]:
        errors.append({"owner": None, "error": resolved["error"]})

    store = load_surfaced_store(store_path)
    pr_result = await scan_pr_attention(
        now=now, gh_runner=gh_runner, cloned_full_names=resolved["full_names"],
        owners=resolved["owners"], store=store, stall_hours=stall_hours, concurrency=concurrency)
    errors.extend(pr_result["errors"])

    if not dry_run:
        pruned = prune_surfaced_store(store, pr_result["open_pr_keys"],
                                      searched_owners=pr_result["searched_owners"])
        save_surfaced_store(store_path, pruned)

    workflow_results = await _bounded_gather(
        resolved["repos"],
        lambda repo: scan_repo_failing_workflows(repo, gh_runner),
        concurrency=concurrency)

    failing_flows: list = []
    for res in workflow_results:
        if res.get("error"):
            errors.append({"owner": res["repo"], "error": res["error"]})
            continue
        failing_flows.extend(res["entries"])

    return {
        "prs": pr_result["attention"],
        "aw_run_prs": pr_result["aw_run_prs"],
        "aw_run_attention": pr_result["aw_run_attention"],
        "failing_flows": failing_flows,
        "counts": {
            **pr_result["counts"],
            "scanned_repos": discovered.get("scanned", 0),
            "mapped_repos": len(repos_by_full_name),
            "failing_flows": len(failing_flows),
            "truncated": bool(pr_result["counts"]["truncated_owners"]),
            "mode": resolved["mode"],
            "watched_repos": len(resolved["repos"]),
        },
        "errors": errors,
        "repos_unmapped": discovered["unmapped"],
    }


class MaintenanceWatchdog:
    """Cached ``ctx.watchdog``-driven poller, PrWatchdog-style, but NOT a
    wrapper around :class:`github_prs.PrWatchdog` — its author-scoped
    discovery is wrong for this sweep (see the module docstring). The gate
    route (``GET /github/maintenance``, card 4185bf3b-9510-81c5) reads
    :meth:`get_cached` and only triggers a poll when the cache is cold
    (``last_poll == 0``); a ~90-repo sweep cannot answer inside a
    synchronous HTTP request, so it goes through :meth:`poll_task` instead
    of calling :meth:`poll` directly — see that method's docstring."""

    def __init__(self, *, base_dir: "str | None" = None, store_path: "str | None" = None,
                 gh_runner: GhRunner = default_gh_runner,
                 git_remote_url: "Callable[[str], str | None]" = _git_remote_url,
                 stall_hours: float = DEFAULT_STALL_HOURS, concurrency: int = GH_MAX_CONCURRENCY,
                 scope_fn: "Callable[[], dict] | None" = None,
                 cache_path: "str | None" = None):
        self._cache_path = cache_path
        self._adopted = False
        self._base_dir = base_dir
        self._store_path = store_path
        self._gh_runner = gh_runner
        self._git_remote_url = git_remote_url
        self._stall_hours = stall_hours
        self._concurrency = concurrency
        self._scope_fn = scope_fn
        self._cache: dict = {
            "prs": [], "aw_run_prs": [], "aw_run_attention": [],
            "failing_flows": [], "counts": {}, "errors": [],
            "last_poll": 0, "error": None,
        }
        self._inflight: "asyncio.Task | None" = None

    def get_cached(self) -> dict:
        self._adopt_shared_cache()
        age = _snapshot_age(self._cache)
        if self._adopted and (age > SHARED_CACHE_MAX_AGE_S or age < -60):
            # An adopted snapshot keeps its age limit: leader stopped
            # publishing -> go cold so the route re-scans, not serve stale.
            self._cache.update({"prs": [], "aw_run_prs": [], "aw_run_attention": [],
                                "failing_flows": [], "counts": {}, "errors": [],
                                "last_poll": 0, "error": None,
                                "order": None, "boot_id": None})
            self._adopted = False
        return dict(self._cache)

    def _adopt_shared_cache(self) -> None:
        try:
            self._adopt_shared_cache_unsafe()
        except (TypeError, ValueError, AttributeError, OverflowError) as e:
            log.warning("github maintenance: ignoring malformed shared snapshot: %s", e)

    def _adopt_shared_cache_unsafe(self) -> None:
        """Adopt the cross-worker snapshot when it is newer than this
        worker's own (or this worker is cold) and not stale."""
        if not self._cache_path:
            return
        snap = load_surfaced_store(self._cache_path)  # fails open to {}
        try:
            last = float(snap.get("last_poll") or 0)
        except (TypeError, ValueError):
            return
        if not last:
            return
        snap_order = snap.get("order")
        if snap_order is not None:
            if isinstance(snap_order, bool) or not isinstance(snap_order, (int, float)) \
                    or not math.isfinite(snap_order) or not math.isfinite(last):
                return  # malformed: skip so the fallback scan recovers
        own_order = self._cache.get("order")
        if (own_order is not None and snap_order is not None
                and snap.get("boot_id") == self._cache.get("boot_id")):
            # same boot: order by the monotonic scan stamp, not wall clock
            if float(snap_order) <= float(own_order):
                return
        elif snap_order is not None and own_order is None:
            pass  # new-format snapshot supersedes a legacy/unordered cache
        elif last <= float(self._cache.get("last_poll") or 0):
            return
        age = _snapshot_age(snap)
        # negative age = clock moved backward since publish: don't trust it
        if age > SHARED_CACHE_MAX_AGE_S or age < -60 or snap.get("error") is not None:
            return
        for key in ("prs", "aw_run_prs", "aw_run_attention", "failing_flows", "counts", "errors"):
            if key in snap:
                self._cache[key] = snap[key]
        self._cache["error"] = None
        self._cache["last_poll"] = last
        self._cache["order"] = snap.get("order")
        self._cache["boot_id"] = snap.get("boot_id")
        self._adopted = True

    def _persist_shared_cache(self, snapshot: dict) -> None:
        """Blocking (flock + file IO): call via ``asyncio.to_thread``.
        Newer-wins under the cross-process lock, ordered by the scan's
        monotonic start stamp (+ boot_id), NOT wall-clock, so a clock
        adjustment can neither block nor reorder publication."""
        if not self._cache_path:
            return
        try:
            with locked_store(self._cache_path):
                current = load_surfaced_store(self._cache_path)
                if current.get("boot_id") == snapshot.get("boot_id"):
                    published = current.get("order")
                    # same validity rule as the reader (_adopt): real finite
                    # number only; anything else is corrupt -> overwrite it
                    try:
                        valid = (not isinstance(published, bool)
                                 and isinstance(published, (int, float))
                                 and math.isfinite(published))
                    except OverflowError:  # e.g. a JSON int like 10**400
                        valid = False
                    if not valid:
                        published = None
                    if published is not None and published >= snapshot["order"]:
                        return
                save_surfaced_store(self._cache_path, snapshot)
        except Exception as e:  # never break the poll over the snapshot
            log.warning("github maintenance shared cache write failed: %s", e)

    def poll_task(self) -> "asyncio.Task":
        """Single-flight entry point for a cold-cache caller (card
        4185bf3b-9510-8132): returns the one scan already in flight on this
        worker, starting a new one only if none is running. Without this,
        every concurrent request hitting a cold cache on the SAME worker
        process started its OWN full ~38s scan — N callers meant N redundant
        sweeps racing each other over the same ``gh`` calls instead of
        sharing one.

        Deliberately a bare :class:`asyncio.Task`, not awaited here: the
        gate route wraps it in ``asyncio.wait_for(asyncio.shield(...))`` so
        a caller that gives up waiting does not cancel the scan out from
        under whoever else (including a later request on this same worker)
        is still waiting on it."""
        if self._inflight is None or self._inflight.done():
            self._inflight = asyncio.ensure_future(self.poll())
        return self._inflight

    async def poll(self, now: "float | None" = None, order: "float | None" = None) -> None:
        now = now if now is not None else time.time()
        order = order if order is not None else time.monotonic()
        try:
            scope = self._scope_fn() if self._scope_fn is not None else None
            result = await scan_maintenance(
                now=now, gh_runner=self._gh_runner, base_dir=self._base_dir,
                git_remote_url=self._git_remote_url,
                stall_hours=self._stall_hours, concurrency=self._concurrency,
                store_path=self._store_path, scope=scope)
            self._cache["prs"] = result["prs"]
            self._cache["aw_run_prs"] = result.get("aw_run_prs", [])
            self._cache["aw_run_attention"] = result.get("aw_run_attention", [])
            self._cache["failing_flows"] = result["failing_flows"]
            self._cache["counts"] = result["counts"]
            self._cache["errors"] = result["errors"]
            self._cache["error"] = ("; ".join(e["error"] for e in result["errors"])
                                    if result["errors"] else None)
        except Exception as e:  # the watchdog task itself must never die
            log.warning("github maintenance scan failed: %s", e)
            self._cache["error"] = str(e)
        self._cache["last_poll"] = now
        self._cache["order"] = order
        self._cache["boot_id"] = _boot_id()
        self._adopted = False
        if self._cache["error"] is None:
            snapshot = dict(self._cache, order=order, boot_id=_boot_id())
            await asyncio.to_thread(self._persist_shared_cache, snapshot)


__all__ = [
    "GhRunner", "default_gh_runner", "parse_github_remote", "map_cloned_repos",
    "discover_github_repos", "filter_prs_to_cloned_repos", "resolve_repo_scope",
    "search_open_prs_for_owner", "view_pr", "surfaced_backoff_state", "load_surfaced_store",
    "save_surfaced_store", "prune_surfaced_store", "default_store_path", "scan_pr_attention",
    "analyze_workflow_runs", "scan_repo_failing_workflows", "scan_maintenance",
    "MaintenanceWatchdog", "DEFAULT_STALL_HOURS", "SURFACE_BACKOFF_CEILING_HOURS",
    "DEFAULT_POLL_INTERVAL_S", "ATTENTION_BADGES",
    "default_cache_path", "default_ping_state_path", "flow_key", "plan_maintenance_pings",
    "DEFAULT_PING_SUMMARY_INTERVAL_HOURS", "locked_store",
]
