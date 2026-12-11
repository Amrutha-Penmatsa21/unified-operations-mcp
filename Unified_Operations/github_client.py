import base64
import os
import subprocess
from pathlib import Path

import requests

API_URL = os.getenv("GITHUB_API_URL", "https://api.github.com").rstrip("/")
TIMEOUT = int(os.getenv("GITHUB_TIMEOUT", "15"))
WEB_URL = os.getenv("GITHUB_WEB_URL", "https://github.com").rstrip("/")


class RepoError(Exception):
    kind = "error"


class RepoUnavailable(RepoError):
    kind = "unavailable"


class RepoAccessDenied(RepoError):
    kind = "denied"


class RepoNotFound(RepoError):
    kind = "not found"


class GitHubClient:
    """GitHub REST API, read only. repo = 'owner/name'."""

    def __init__(self, repo, token=None, api=None, timeout=None, session=None):
        self.repo = repo
        self.api = (api or API_URL).rstrip("/")
        self.timeout = timeout or TIMEOUT
        self._token = token if token is not None else os.getenv("GITHUB_TOKEN", "")
        self._http = session or requests.Session()
        self._cache = {}
        self.calls = 0
        self.source = f"GitHub {repo}"

    def web_url(self, path, ref, start=None, end=None):
        return f"{WEB_URL}/{self.repo}/blob/{ref}/{path}" + (f"#L{start}-L{end}" if start else "")

    def _get(self, url, params=None, absolute=False):
        key = (url, tuple(sorted((params or {}).items())))
        if key in self._cache:
            return self._cache[key]
        headers = {"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28",
                   "User-Agent": "io-service-health-ai-agent"}
        if self._token:
            headers["Authorization"] = f"Bearer {self._token}"
        self.calls += 1
        try:
            r = self._http.get(f"{self.api}{url}" if absolute else f"{self.api}/repos/{self.repo}{url}",
                               params=params, headers=headers, timeout=self.timeout)
        except requests.RequestException as e:            # the message never contains the token (it is a header)
            raise RepoUnavailable(f"GitHub could not be reached ({type(e).__name__})") from None
        if r.status_code in (401, 403):
            limit = r.headers.get("X-RateLimit-Remaining") == "0"
            raise RepoAccessDenied("GitHub rate limit reached" if limit else
                                   f"GitHub access denied (HTTP {r.status_code}) - check GITHUB_TOKEN and its "
                                   f"repository permission")
        if r.status_code == 404:
            if not self._token:
                raise RepoAccessDenied(f"{self.repo} not found or private - GITHUB_TOKEN is not set")
            raise RepoNotFound(f"not found in {self.repo}: {url.split('?')[0]}")
        if r.status_code >= 500:
            raise RepoUnavailable(f"GitHub server error (HTTP {r.status_code})")
        if r.status_code >= 400:
            raise RepoError(f"GitHub request failed (HTTP {r.status_code})")
        data = r.json()
        self._cache[key] = data
        return data

    def file(self, path, ref):
        data = self._get(f"/contents/{path}", {"ref": ref})
        if isinstance(data, list) or data.get("type") != "file":
            raise RepoNotFound(f"{path} is not a file")
        return base64.b64decode(data.get("content") or "").decode("utf-8", errors="replace")

    def tree(self, ref):
        data = self._get(f"/git/trees/{ref}", {"recursive": "1"})
        return [x["path"] for x in data.get("tree") or [] if x.get("type") == "blob"]

    def commit(self, ref):
        d = self._get(f"/commits/{ref}")
        c = d.get("commit") or {}
        return {"sha": d.get("sha"), "message": (c.get("message") or "").strip(),
                "date": (c.get("committer") or {}).get("date"), "author": (c.get("author") or {}).get("name"),
                "parents": [p.get("sha") for p in d.get("parents") or []],
                "files": [{"path": f.get("filename"), "status": f.get("status"), "patch": f.get("patch") or ""}
                          for f in d.get("files") or []]}

    def compare(self, base, head):
        d = self._get(f"/compare/{base}...{head}")
        return {"status": d.get("status"), "ahead_by": d.get("ahead_by", 0), "behind_by": d.get("behind_by", 0),
                "files": [f.get("filename") for f in d.get("files") or []]}

    def branch_head(self, branch):
        return self._get(f"/commits/{branch}").get("sha")

    def search(self, text, ref=None):
        data = self._get("/search/code", {"q": f'"{text}" repo:{self.repo}'}, absolute=True)
        return [x.get("path") for x in data.get("items") or []]


class LocalGitRepo:
    """A local clone, read with read-only git commands. The repository's code is never executed."""

    def __init__(self, path, repo_name=None):
        self.path = Path(path)
        self.repo = repo_name or self.path.name
        self.source = f"local clone {self.path.name}"
        self.calls = 0

    def web_url(self, path, ref, start=None, end=None):
        return f"{WEB_URL}/{self.repo}/blob/{ref}/{path}" + (f"#L{start}-L{end}" if start else "") \
            if "/" in self.repo else ""

    def _git(self, *args):
        if not (self.path / ".git").exists() and not (self.path / "HEAD").exists():
            raise RepoUnavailable(f"local repository {self.path} not found")
        self.calls += 1
        try:
            r = subprocess.run(["git", "-C", str(self.path), *args],
                               capture_output=True, text=True, timeout=30, encoding="utf-8", errors="replace")
        except (OSError, subprocess.TimeoutExpired) as e:
            raise RepoUnavailable(f"git could not be run ({type(e).__name__})") from None
        if r.returncode != 0:
            raise RepoNotFound((r.stderr or "git error").strip().splitlines()[-1][:160])
        return r.stdout

    def file(self, path, ref):
        return self._git("show", f"{ref}:{path}")

    def tree(self, ref):
        return [x for x in self._git("ls-tree", "-r", "--name-only", ref).splitlines() if x]

    def commit(self, ref):
        head = self._git("show", "-s", "--format=%H%n%P%n%cI%n%an%n%B", ref).splitlines()
        files, current = [], None
        for line in self._git("show", "--format=", "--patch", "--no-color", ref).splitlines():
            if line.startswith("diff --git "):
                current = {"path": line.split(" b/", 1)[-1], "status": "modified", "patch": ""}
                files.append(current)
            elif current is not None and (line.startswith(("@@", "+", "-", " ")) and
                                          not line.startswith(("+++", "---"))):
                current["patch"] += line + "\n"
        return {"sha": head[0], "parents": head[1].split(), "date": head[2], "author": head[3],
                "message": "\n".join(head[4:]).strip(), "files": files}

    def compare(self, base, head):
        ahead = int(self._git("rev-list", "--count", f"{base}..{head}").strip() or 0)
        behind = int(self._git("rev-list", "--count", f"{head}..{base}").strip() or 0)
        files = [x for x in self._git("diff", "--name-only", base, head).splitlines() if x]
        status = "identical" if not ahead and not behind else "ahead" if not behind else "diverged"
        return {"status": status, "ahead_by": ahead, "behind_by": behind, "files": files}

    def branch_head(self, branch):
        return self._git("rev-parse", branch).strip()

    def search(self, text, ref=None):
        try:
            out = self._git("grep", "-l", "-F", text, ref or "HEAD")
        except RepoNotFound:                       # git grep exits 1 when nothing matches
            return []
        return [line.split(":", 1)[1] for line in out.splitlines() if ":" in line]


def client_for(cfg):
    """
    Select the repository backend.

    Priority:
    1. Explicit local clone
    2. GitHub MCP when enabled
    3. Existing GitHub REST client

    Existing behavior remains the default.
    """

    local = (
        os.getenv("CODE_REPO_LOCAL_PATH")
        or cfg.get("local_path")
    )

    if local:
        return LocalGitRepo(
            local,
            cfg.get("repo")
        )

    repo = cfg.get("repo")

    if not repo:
        raise RepoUnavailable(
            "no repository configured"
        )

    use_mcp = (
        os.getenv(
            "USE_GITHUB_MCP",
            "false"
        ).strip().lower() == "true"
    )

    if use_mcp:

        from mcp_integration.github_bridge import (
            GitHubMCPClient
        )

        return GitHubMCPClient(repo)

    return GitHubClient(repo)