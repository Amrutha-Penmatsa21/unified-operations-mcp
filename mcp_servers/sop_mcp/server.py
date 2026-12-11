"""
Custom SOP MCP Server for Unified Operations.

Phase 4:
- Read-only access to approved SOP documents
- Read-only access to runbooks.json
- Keyword-based SOP search
- No remediation execution
- No incident updates
"""

import json
import os
import re

from pathlib import Path
from typing import Any

from mcp.server.fastmcp import FastMCP


# ============================================================
# CONFIGURATION
# ============================================================

SERVER_NAME = "Unified Operations SOP MCP"

PROJECT_ROOT = Path(
    os.environ.get(
        "SOP_PROJECT_ROOT",
        "/project"
    )
).resolve()

OPERATIONS_ROOT = PROJECT_ROOT / "Unified_Operations"

KNOWLEDGE_ROOT = OPERATIONS_ROOT / "knowledge"

RUNBOOKS_FILE = OPERATIONS_ROOT / "runbooks.json"


# Explicit approved-document allowlist.
# External downloaded knowledge is deliberately excluded.

APPROVED_DOCUMENTS = {
    "appdynamics_alerts_poc.md": (
        KNOWLEDGE_ROOT / "appdynamics_alerts_poc.md"
    )
}


MAX_DOCUMENT_CHARACTERS = 100000
MAX_SEARCH_RESULTS = 10


# ============================================================
# MCP SERVER
# ============================================================

mcp = FastMCP(SERVER_NAME)


# ============================================================
# COMMON HELPERS
# ============================================================

def error_result(message: str) -> dict:
    return {
        "success": False,
        "error": message
    }


def success_result(data: Any) -> dict:
    return {
        "success": True,
        "data": data
    }


def read_text_file(path: Path) -> str:

    if not path.is_file():
        raise FileNotFoundError(
            f"Required knowledge file not found: {path.name}"
        )

    content = path.read_text(
        encoding="utf-8-sig"
    )

    if len(content) > MAX_DOCUMENT_CHARACTERS:
        raise ValueError(
            f"Document exceeds the allowed size: {path.name}"
        )

    return content


def load_runbooks() -> Any:

    text = read_text_file(RUNBOOKS_FILE)

    return json.loads(text)


def tokenize(text: str) -> set[str]:

    return set(
        re.findall(
            r"[a-z0-9_]+",
            text.lower()
        )
    )


# ============================================================
# TOOL 1: LIST SOP DOCUMENTS
# ============================================================

@mcp.tool()
def list_sop_documents() -> dict:
    """
    List approved SOP documents available through MCP.

    Only explicitly approved documents are included.
    """

    documents = []

    for document_id, path in APPROVED_DOCUMENTS.items():

        documents.append({
            "document_id": document_id,
            "available": path.is_file(),
            "type": "approved_sop_document"
        })

    return success_result({
        "documents": documents,
        "count": len(documents)
    })


# ============================================================
# TOOL 2: GET SOP DOCUMENT
# ============================================================

@mcp.tool()
def get_sop_document(document_id: str) -> dict:
    """
    Retrieve the contents of an approved SOP document.

    Arbitrary file paths are not accepted.
    """

    path = APPROVED_DOCUMENTS.get(document_id)

    if path is None:
        return error_result(
            "Document is not in the approved SOP allowlist."
        )

    try:

        content = read_text_file(path)

        return success_result({
            "document_id": document_id,
            "content": content,
            "source_type": "approved_sop_document",
            "read_only": True
        })

    except (OSError, ValueError) as error:

        return error_result(str(error))


# ============================================================
# TOOL 3: SEARCH SOP
# ============================================================

@mcp.tool()
def search_sop(
    query: str,
    max_results: int = 5
) -> dict:
    """
    Search approved SOP documents using keyword matching.

    This is deterministic keyword retrieval.
    It does not use an LLM or claim semantic RAG coverage.
    """

    if not query or not query.strip():
        return error_result(
            "Search query cannot be empty."
        )

    max_results = max(
        1,
        min(int(max_results), MAX_SEARCH_RESULTS)
    )

    query_words = tokenize(query)

    if not query_words:
        return error_result(
            "Search query contains no searchable terms."
        )

    matches = []

    for document_id, path in APPROVED_DOCUMENTS.items():

        try:
            content = read_text_file(path)

        except (OSError, ValueError):
            continue

        # Search paragraph-level sections.
        sections = re.split(
            r"\n\s*\n",
            content
        )

        for section_number, section in enumerate(
            sections,
            start=1
        ):

            section_words = tokenize(section)

            overlap = query_words.intersection(
                section_words
            )

            if not overlap:
                continue

            score = len(overlap) / len(query_words)

            matches.append({
                "document_id": document_id,
                "section_number": section_number,
                "score": round(score, 3),
                "matched_terms": sorted(overlap),
                "excerpt": section[:1500],
                "source_type": "approved_sop_document"
            })

    matches.sort(
        key=lambda item: item["score"],
        reverse=True
    )

    selected = matches[:max_results]

    return success_result({
        "query": query,
        "matches": selected,
        "returned_count": len(selected),
        "retrieval_method": "keyword",
        "coverage_verified": False
    })


# ============================================================
# TOOL 4: GET RUNBOOKS
# ============================================================

@mcp.tool()
def get_runbooks() -> dict:
    """
    Retrieve the existing runbooks.json data.

    No runbook commands are executed.
    """

    try:

        runbooks = load_runbooks()

        return success_result({
            "runbooks": runbooks,
            "source": "runbooks.json",
            "read_only": True
        })

    except (OSError, ValueError, json.JSONDecodeError) as error:

        return error_result(str(error))

# ============================================================
# EXISTING APPROVED SOP INTEGRATION
# ============================================================

from sop_adapter import (
    list_approved_sops_data,
    match_approved_sop_data,
    check_sop_coverage_data,
    find_runbook_candidates_data,
)


@mcp.tool()
def list_approved_sops() -> dict:
    """
    List approved SOP entries from the existing
    Unified Operations SOP library.
    """
    return list_approved_sops_data()


@mcp.tool()
def match_approved_sop(
    error_message: str
) -> dict:
    """
    Match an error against the existing approved SOPs.

    Approved steps are returned unchanged.
    No remediation is executed.
    """
    return match_approved_sop_data(
        error_message
    )


@mcp.tool()
def check_sop_coverage(
    error_message: str
) -> dict:
    """
    Determine whether an error has an approved SOP.

    Unknown errors are classified as Not in SOP.
    """
    return check_sop_coverage_data(
        error_message
    )


@mcp.tool()
def find_runbook_candidates(
    error_message: str
) -> dict:
    """
    Identify possible approved runbooks.

    This tool never executes remediation.
    """
    return find_runbook_candidates_data(
        error_message
    )


# ============================================================
# START SERVER
# ============================================================

if __name__ == "__main__":

    # stdio is used by the Python MCP client.
    # Do not print application logs to stdout.

    mcp.run(transport="stdio")