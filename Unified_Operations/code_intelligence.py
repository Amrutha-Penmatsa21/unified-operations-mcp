import json
import os
import re
from pathlib import Path

import error_analyzer
import github_client
from github_client import RepoAccessDenied, RepoError, RepoNotFound, RepoUnavailable

REPOS_FILE = Path(os.getenv("CODE_REPOS_FILE", Path(__file__).resolve().parent / "code_repos.json"))
MAX_SNIPPETS = int(os.getenv("CODE_MAX_SNIPPETS", "3"))
SNIPPET_LINES = int(os.getenv("CODE_SNIPPET_LINES", "12"))
COMMIT_LOOKBACK = int(os.getenv("CODE_COMMIT_LOOKBACK", "3"))
SEARCH_FILES = int(os.getenv("CODE_SEARCH_FILES", "3"))
SHA = re.compile(r"^[0-9a-f]{7,40}$")
SIG = re.compile(r"^\s*(?:@\w+(?:\([^)]*\))?\s+)*(?:(?:public|private|protected|static|final|synchronized|abstract|"
                 r"default|native)\s+)*(?:<[^>]+>\s+)?(?:[\w.$<>\[\]?, ]+\s+)?(\w+)\s*\([^;]*$")


def repo_config(application):
    """The repository entry for an application (GITHUB_REPO / GITHUB_BRANCH override the file)."""
    try:
        repos = json.loads(REPOS_FILE.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        repos = {}
    cfg = dict(repos.get(application or "") or {})
    if not cfg and len([k for k in repos if not k.startswith("_")]) == 1 and not application:
        cfg = dict(next(v for k, v in repos.items() if not k.startswith("_")))
    if os.getenv("GITHUB_REPO"):
        cfg["repo"] = os.getenv("GITHUB_REPO")
    if os.getenv("GITHUB_BRANCH"):
        cfg["branch"] = os.getenv("GITHUB_BRANCH")
    if cfg:
        cfg.setdefault("branch", "main")
        cfg.setdefault("source_roots", ["src/main/java"])
        cfg.setdefault("config_files", [])
    return cfg or None


def _path_for(frame, tree, roots):
    rel = frame["cls"].split("$")[0].replace(".", "/") + ".java"
    for root in roots:
        if f"{root.rstrip('/')}/{rel}" in tree:
            return f"{root.rstrip('/')}/{rel}"
    hits = [p for p in tree if p.endswith("/" + rel) or p == rel]
    if not hits and frame.get("file"):
        hits = [p for p in tree if p.rsplit("/", 1)[-1] == frame["file"]]
    return hits[0] if len(hits) == 1 else (sorted(hits, key=len)[0] if hits else None)


def method_range(lines, name, line_no):
    """(first, last) 1-based lines of the method 'name' around line_no (a window if the method is not found)."""
    start = None
    for i in range(min(line_no, len(lines)) - 1, -1, -1):
        m = SIG.match(lines[i])
        if m and m.group(1) == name and not lines[i].strip().startswith(("return", "throw", "new ")):
            start = i
            break
        if lines[i].startswith(("}", "public class", "class ")) and i < line_no - 1:
            break
    if start is None:
        return max(1, line_no - SNIPPET_LINES // 2), min(len(lines), line_no + SNIPPET_LINES // 2)
    depth, opened = 0, False
    for j in range(start, len(lines)):
        code = re.sub(r'"(?:\\.|[^"\\])*"', '""', lines[j])           # braces inside strings do not count
        depth += code.count("{") - code.count("}")
        opened = opened or "{" in code
        if opened and depth <= 0:
            return start + 1, j + 1
    return start + 1, min(len(lines), line_no + SNIPPET_LINES // 2)


def _snippet(lines, first, last, line_no):
    """At most SNIPPET_LINES lines of [first, last] around line_no, numbered, common indent removed."""
    if last - first + 1 > SNIPPET_LINES:
        lo = max(first, line_no - (SNIPPET_LINES * 2) // 3)
        hi = min(last, lo + SNIPPET_LINES - 1)
        lo = max(first, hi - SNIPPET_LINES + 1)
        first, last = lo, hi
    chosen = list(range(first, last + 1))
    indent = min((len(lines[n - 1]) - len(lines[n - 1].lstrip()) for n in chosen if lines[n - 1].strip()), default=0)
    text = "\n".join(f"{n}| {lines[n - 1][indent:].rstrip()}" for n in chosen)
    return first, last, text


def _properties(text):
    out = {}
    for n, line in enumerate(text.splitlines(), 1):
        s = line.strip()
        if s and not s.startswith(("#", "!")) and "=" in s:
            k, v = s.split("=", 1)
            out[k.strip()] = (n, v.strip())
    return out


def _changed_lines(patch, limit=6):
    rows = [x for x in (patch or "").splitlines() if x[:1] in "+-" and not x.startswith(("+++", "---"))]
    return rows[:limit]


def investigate(analysis, client=None, cfg=None):
    a = analysis or {}
    out = {"ok": False, "repo": None, "source": None, "branch": None, "ref": None, "ref_kind": None,
           "deployed_commit": a.get("gitCommit"), "head": None, "version_note": "", "version_match": None,
           "findings": [], "limitations": [], "calls": 0, "searched": False}
    cfg = cfg or repo_config(a.get("application"))
    if not cfg:
        out["limitations"].append(f"No source repository is configured for application "
                                  f"'{a.get('application') or 'unknown'}' (code_repos.json) - code not inspected")
        return out
    out["repo"], out["branch"] = cfg.get("repo"), cfg["branch"]
    try:
        client = client or github_client.client_for(cfg)
        out["source"] = client.source
        return _investigate(a, client, cfg, out)
    except RepoAccessDenied as e:
        out["limitations"].append(f"Source code not inspected - access denied: {e}")
        out["error"] = "denied"
    except RepoUnavailable as e:
        out["limitations"].append(f"Source code not inspected - repository not reachable: {e}")
        out["error"] = "unavailable"
    except RepoError as e:
        out["limitations"].append(f"Source code not inspected - {e}")
        out["error"] = "error"
    finally:
        out["calls"] = getattr(client, "calls", 0) if client else 0
    return out


def _investigate(a, client, cfg, out):
    branch = cfg["branch"]
    head = client.branch_head(branch)
    out["head"] = head
    deployed = (a.get("gitCommit") or "").strip().lower()
    deployed_commit = None
    if SHA.match(deployed):
        try:
            deployed_commit = client.commit(deployed)
        except RepoNotFound:
            out["limitations"].append(f"The deployed commit {deployed[:12]} from the logs is not in {cfg['repo']} - "
                                      f"the branch {branch} was inspected instead")
    if deployed_commit:
        ref, out["ref_kind"] = deployed_commit["sha"], "deployed"
        out["version_match"] = True
        out["version_note"] = (f"Inspected the deployed commit {ref[:7]} (version {a.get('appVersion') or 'unknown'}, "
                               f"from the order's logs) - the same code that was running")
    else:
        ref, out["ref_kind"] = head, "branch"
        out["version_match"] = False
        out["version_note"] = (f"Inspected branch {branch} at {head[:7]} - "
                               + ("the logs do not say which commit was deployed" if not deployed else
                                  "the deployed commit was not found") + "; this may differ from the running code")
    out["ref"] = ref
    changed_since = set()
    if deployed_commit and head and head != ref:
        try:
            cmp = client.compare(ref, head)
            changed_since = set(cmp["files"])
            if cmp["ahead_by"]:
                out["version_note"] += (f". Branch {branch} is {cmp['ahead_by']} commit(s) ahead of the deployed "
                                        f"version")
        except RepoError:
            pass
    tree = client.tree(ref)
    roots = cfg.get("source_roots") or ["src/main/java"]
    files = {}

    def text_of(path):
        if path not in files:
            files[path] = client.file(path, ref)
        return files[path]

    frames = a.get("throw_frames") or []
    for f in frames:
        if len([x for x in out["findings"] if x["kind"] == "code"]) >= MAX_SNIPPETS:
            break
        path = _path_for(f, tree, roots)
        if not path:
            out["limitations"].append(f"{f.get('file') or f['cls']} (class {f['cls']}) from the stack trace is not in "
                                      f"{cfg['repo']} at {ref[:7]} - that frame could not be inspected")
            continue
        lines = text_of(path).splitlines()
        if not f.get("line") or f["line"] > len(lines):
            out["limitations"].append(f"{path} has no line {f.get('line')} at {ref[:7]} - the stack trace does not "
                                      f"match this version of the code")
            continue
        method = error_analyzer.real_method(f["method"])
        first, last = method_range(lines, method, f["line"])
        first, last, snippet = _snippet(lines, first, last, f["line"])
        out["findings"].append({"kind": "code", "path": path, "method": method, "class": f["cls"],
                                "line": f["line"], "start": first, "end": last, "text": snippet,
                                "line_text": lines[f["line"] - 1].strip(), "ref": ref,
                                "url": client.web_url(path, ref, first, last),
                                "changed_since_deployed": path in changed_since})
    if not frames and (a.get("failure") or {}).get("exception"):
        _search(a, client, tree, ref, text_of, out, changed_since)

    # configuration the inspected classes read
    used_files = [x["path"] for x in out["findings"] if x["kind"] in ("code", "search")]
    for cpath in cfg.get("config_files") or []:
        if cpath not in tree:
            continue
        props = _properties(text_of(cpath))
        keys = [k for k in props if any(f'"{k}"' in text_of(p) or "${" + k in text_of(p) for p in used_files)]
        if keys:
            items = sorted((props[k][0], f"{k}={props[k][1]}") for k in keys)
            out["findings"].append({"kind": "config", "path": cpath, "ref": ref, "items": items,
                                    "text": "\n".join(f"{n}| {kv}" for n, kv in items),
                                    "url": client.web_url(cpath, ref), "changed_since_deployed": cpath in changed_since})
            used_files.append(cpath)

    # the deployed commit (and a few before it) when they changed these files
    sha, seen = ref, 0
    while sha and seen <= COMMIT_LOOKBACK:
        try:
            c = client.commit(sha)
        except RepoError:
            break
        config_keys = [kv.split("=", 1)[0] for x in out["findings"] if x["kind"] == "config" for _, kv in x["items"]]
        rows, touched = [], []
        for f in c["files"] if c["parents"] else []:        # the initial import says nothing about a change
            if f["path"] not in used_files:
                continue
            changed = _changed_lines(f["patch"], 40)
            if f["path"] in (cfg.get("config_files") or []):
                changed = [r for r in changed if any(r[1:].strip().startswith(k + "=") for k in config_keys)]
            else:
                changed = [r for r in changed if r[1:].strip() and not r[1:].strip().startswith(("import ", "//"))]
            if changed:
                touched.append(f)
                rows += changed[:6]
        if touched:
            out["findings"].append({"kind": "commit", "sha": c["sha"], "message": c["message"].splitlines()[0],
                                    "date": c["date"], "files": [f["path"] for f in touched], "ref": c["sha"],
                                    "deployed": c["sha"] == ref and out["ref_kind"] == "deployed",
                                    "text": "\n".join(rows[:8]), "url": client.web_url("", c["sha"])
                                    .replace("/blob/", "/commit/").rstrip("/")})
        sha, seen = (c["parents"] or [None])[0], seen + 1
    out["ok"] = bool(out["findings"])
    if not out["findings"] and not out["limitations"]:
        out["limitations"].append("No relevant source code could be located for this error")
    return out


def _search(a, client, tree, ref, text_of, out, changed_since):
    """No stack trace: look for the code that throws the exception, by name - lower confidence."""
    out["searched"] = True
    fail = a["failure"]
    simple = fail["exception"].rsplit(".", 1)[-1].split("$")[0]
    words = {w.lower() for w in re.findall(r"[A-Z][a-z]+|[a-z]+", f"{fail.get('service')} {fail.get('operation')}")
             if len(w) > 3}
    java = [p for p in tree if p.endswith(".java") and "/exception/" not in p and "/test" not in p.lower()]
    try:                                  # files that mention the exception (git grep / GitHub code search)
        found = [p for p in client.search(simple, ref) if p in java]
        how = "search for the exception name"
    except RepoError:                     # e.g. code search needs a token: rank the file names instead
        found, how = [], "file names"
    ranked = found + sorted([p for p in java if p not in found], key=lambda p: -sum(w in p.lower() for w in words))
    looked = 0
    for path in ranked[:max(SEARCH_FILES * 3, 6)]:
        if looked >= SEARCH_FILES:
            break
        text = text_of(path)
        looked += 1
        lines = text.splitlines()
        hit = next((n for n, line in enumerate(lines, 1) if f"new {simple}(" in line), None)
        if hit:
            name = next((m.group(1) for m in (SIG.match(lines[i]) for i in range(hit - 1, -1, -1)) if m), "?")
            first, last = method_range(lines, name, hit)
            first, last, snippet = _snippet(lines, first, last, hit)
            out["findings"].append({"kind": "search", "path": path, "method": name, "class": "", "line": hit,
                                    "start": first, "end": last, "text": snippet, "line_text": lines[hit - 1].strip(),
                                    "ref": ref, "url": client.web_url(path, ref, first, last),
                                    "changed_since_deployed": path in changed_since})
            break
    found_it = any(f["kind"] == "search" for f in out["findings"])
    out["limitations"].append("No stack trace in the logs: " + (
        f"the code that throws '{simple}' was located by {how} ({looked} file(s) read) - lower confidence than a "
        f"stack-trace location" if found_it else f"no code that throws '{simple}' was found ({looked} file(s) read)"))


def evidence_lines(res):
    """(source, text) pairs for the evidence list - one per finding / limitation."""
    if not res:
        return []
    repo, out = res.get("repo") or "-", []
    if res.get("ref"):
        out.append((f"GitHub {repo}", f"VERSION {res['version_note']}"))
    for f in res.get("findings") or []:
        at = f"{repo}@{(f.get('ref') or '')[:7]}"
        if f["kind"] in ("code", "search"):
            how = "found by search, no stack trace" if f["kind"] == "search" else f"stack-trace line {f['line']}"
            note = " (file changed on the branch since the deployed version)" if f.get("changed_since_deployed") else ""
            out.append((f"{at} {f['path']}",
                        f"CODE {f['path'].rsplit('/', 1)[-1]} {f['method']}() lines {f['start']}-{f['end']} "
                        f"({how}){note}:\n{f['text']}"))
        elif f["kind"] == "config":
            out.append((f"{at} {f['path']}", f"CONFIG {f['path']}:\n{f['text']}"))
        elif f["kind"] == "commit":
            out.append((f"{repo}@{f['sha'][:7]}",
                        f"COMMIT {f['sha'][:7]} {'(the deployed commit) ' if f.get('deployed') else ''}"
                        f"\"{f['message']}\" changed {', '.join(f['files'])}:\n{f['text']}"))
    for x in res.get("limitations") or []:
        out.append((f"GitHub {repo}", f"LIMITATION {x}"))
    return out
