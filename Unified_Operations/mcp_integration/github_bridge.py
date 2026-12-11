"""
GitHub MCP bridge for Unified Operations.

Preserves the GitHubClient interface expected by
code_intelligence.py.

MCP-backed operations:
- branch_head
- tree
- file
- commit metadata and patches

Existing read-only REST operations:
- compare
- search
- missing commit parent metadata

No repository modifications are performed.
"""

import asyncio
import json
import os

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

from .mcp_config import get_github_client

from github_client import (
    GitHubClient,
    RepoError,
    RepoNotFound,
    RepoUnavailable,
    RepoAccessDenied,
)


class GitHubMCPClient(GitHubClient):

    def __init__(self, repo, token=None, **kwargs):

        rest_token = (
            token
            if token is not None
            else os.getenv("GITHUB_TOKEN")
            or os.getenv("GITHUB_PERSONAL_ACCESS_TOKEN")
        )

        super().__init__(
            repo,
            token=rest_token,
            **kwargs
        )

        if "/" not in repo:
            raise ValueError(
                "Repository must use owner/name format."
            )

        self.owner, self.repo_name = repo.split("/", 1)

        self.source = f"GitHub MCP {repo}"

    # ========================================================
    # MCP CONNECTION
    # ========================================================

    async def _invoke(self, tool_name, arguments):

        client = get_github_client()

        params = StdioServerParameters(
            command=client.command,
            args=client.args,
            env=client.environment
        )

        async with stdio_client(params) as (read, write):

            async with ClientSession(
                read,
                write
            ) as session:

                await session.initialize()

                result = await session.call_tool(
                    tool_name,
                    arguments=arguments
                )

                if result.is_error:
                    raise RepoUnavailable(
                        f"GitHub MCP tool failed: {tool_name}"
                    )

                return result

    def _call_mcp(self, tool_name, arguments):

        try:
            asyncio.get_running_loop()

        except RuntimeError:

            try:
                result = asyncio.run(
                    self._invoke(
                        tool_name,
                        arguments
                    )
                )

                self.calls += 1

                return result

            except RepoError:
                raise

            except Exception as error:
                raise RepoUnavailable(
                    f"GitHub MCP unavailable: "
                    f"{type(error).__name__}: {error}"
                ) from error

        raise RepoUnavailable(
            "Synchronous GitHub MCP call cannot run "
            "inside an active asyncio event loop."
        )

    # ========================================================
    # RESPONSE EXTRACTION
    # ========================================================

    @staticmethod
    def _json_response(result):

        structured = getattr(
            result,
            "structured_content",
            None
        )

        if isinstance(structured, dict):
            return structured.get("result", structured)

        for item in result.content:

            if item.type != "text":
                continue

            try:
                data = json.loads(item.text)

                if isinstance(data, dict):
                    return data

            except (json.JSONDecodeError, TypeError):
                continue

        raise RepoUnavailable(
            "GitHub MCP returned no JSON response."
        )

    # ========================================================
    # BRANCH HEAD
    # ========================================================

    def branch_head(self, branch):

        result = self._call_mcp(
            "get_commit",
            {
                "owner": self.owner,
                "repo": self.repo_name,
                "sha": branch,
                "detail": "none"
            }
        )

        data = self._json_response(result)

        sha = data.get("sha")

        if not sha:
            raise RepoNotFound(
                f"Branch {branch} was not found."
            )

        return sha

    # ========================================================
    # REPOSITORY TREE
    # ========================================================

    def tree(self, ref):

        result = self._call_mcp(
            "get_repository_tree",
            {
                "owner": self.owner,
                "repo": self.repo_name,
                "tree_sha": ref,
                "recursive": True
            }
        )

        data = self._json_response(result)

        if data.get("truncated"):
            raise RepoUnavailable(
                "GitHub MCP returned a truncated repository tree."
            )

        entries = data.get("tree")

        if not isinstance(entries, list):
            raise RepoUnavailable(
                "GitHub MCP returned an invalid tree."
            )

        return [
            item["path"]
            for item in entries
            if item.get("type") == "blob"
            and item.get("path")
        ]

    # ========================================================
    # SOURCE FILE CONTENT
    # ========================================================

    def file(self, path, ref):

        result = self._call_mcp(
            "get_file_contents",
            {
                "owner": self.owner,
                "repo": self.repo_name,
                "path": path,
                "sha": ref
            }
        )

        for item in result.content:

            if item.type != "resource":
                continue

            resource = item.resource

            text = getattr(resource, "text", None)

            if isinstance(text, str):
                return text

            blob = getattr(resource, "blob", None)

            if isinstance(blob, str):

                import base64

                return base64.b64decode(
                    blob
                ).decode(
                    "utf-8",
                    errors="replace"
                )

        raise RepoUnavailable(
            f"GitHub MCP returned no source text for {path}."
        )

    # ========================================================
