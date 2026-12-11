"""
Read-only adapter for existing Unified Operations SOP knowledge.

Uses the original sop_knowledge.py matching logic.
Does not execute runbooks or remediation actions.
"""

import importlib.util
import json
import re
from pathlib import Path


PROJECT_ROOT = Path("/project")

OPERATIONS_ROOT = PROJECT_ROOT / "Unified_Operations"

SOP_FILE = OPERATIONS_ROOT / "sop_knowledge.py"

RUNBOOKS_FILE = OPERATIONS_ROOT / "runbooks.json"


def load_sop_module():
    """Load the existing approved SOP library."""

    if not SOP_FILE.is_file():
        raise FileNotFoundError(
            "Existing sop_knowledge.py not found"
        )

    spec = importlib.util.spec_from_file_location(
        "unified_sop_knowledge",
        SOP_FILE
    )

    if spec is None or spec.loader is None:
        raise RuntimeError(
            "Unable to load SOP module"
        )

    module = importlib.util.module_from_spec(spec)

    spec.loader.exec_module(module)

    return module


def list_approved_sops_data():
    """Return approved SOP metadata."""

    module = load_sop_module()

    entries = []

    for sop in module.SOP:
        entries.append({
            "key": sop["key"],
            "category": sop["category"],
            "patterns": sop["patterns"],
            "approved_steps_count": len(
                sop["solution"]
            )
        })

    return {
        "success": True,
        "count": len(entries),
        "sops": entries
    }


def match_approved_sop_data(error_message):
    """Use the original deterministic SOP matching."""

    module = load_sop_module()

    matched = module.match(error_message)

    if matched is None:
        return {
            "success": True,
            "matched": False,
            "category": "Not in SOP",
            "sop_key": None,
            "approved_steps": [],
            "root_cause": [],
            "escalation_required": True,
            "remediation_authorized": False
        }

    return {
        "success": True,
        "matched": True,
        "sop_key": matched["key"],
        "category": matched["category"],
        "approved_steps": list(
            matched["solution"]
        ),
        "root_cause": list(
            matched["root_cause"]
        ),
        "escalation_required": False,
        "remediation_authorized": False,
        "source": "sop_knowledge.py"
    }


def check_sop_coverage_data(error_message):
    """Determine whether an approved SOP exists."""

    module = load_sop_module()

    matched = module.match(error_message)

    return {
        "success": True,
        "error_message": error_message,
        "covered": matched is not None,
        "sop_key": (
            matched["key"]
            if matched else None
        ),
        "category": (
            matched["category"]
            if matched else "Not in SOP"
        ),
        "escalation_required": matched is None,
        "approved_steps_available": (
            len(matched["solution"])
            if matched else 0
        )
    }


def find_runbook_candidates_data(error_message):
    """
    Read-only runbook matching.

    Uses the same error-code and keyword selection
    rules as the existing runbooks.candidates() function.

    Does not import or invoke execution functions.
    """

    if not RUNBOOKS_FILE.is_file():
        raise FileNotFoundError(
            "runbooks.json not found"
        )

    data = json.loads(
        RUNBOOKS_FILE.read_text(
            encoding="utf-8-sig"
        )
    )

    runbooks = data.get("runbooks") or []

    text = error_message or ""

    low = text.lower()

    codes = set(
        re.findall(
            r"\b([A-Z]{2,6}\d{2,4})\b",
            text
        )
    )

    matches = []

    for runbook in runbooks:

        match_rules = runbook.get("match") or {}

        error_codes = set(
            match_rules.get("error_codes") or []
        )

        keywords = (
            match_rules.get("keywords") or []
        )

        code_match = bool(
            codes.intersection(error_codes)
        )

        keyword_match = any(
            keyword.lower() in low
            for keyword in keywords
        )

        if code_match or keyword_match:

            matches.append({
                "id": runbook["id"],
                "title": runbook["title"],
                "approved_by": runbook.get(
                    "approved_by"
                ),
                "steps": runbook.get(
                    "steps", []
                ),
                "candidate_only": True,
                "execution_performed": False
            })

    return {
        "success": True,
        "candidate_count": len(matches),
        "candidates": matches,
        "execution_performed": False
    }