from typing import Annotated, TypedDict


def merge(old, new):
    return {**(old or {}), **(new or {})}


class WorkflowState(TypedDict, total=False):
    key: str                                    # 'order:<orderId>' - the record under investigation
    ticket: dict                                # Order Receiver: incident number, sys_id, order id, error ...
    valid: bool                                 # Order Receiver: enough to investigate?
    classification: dict                        # Error Classification: category, error code, SOP key, needs
    plan: dict                                  # Coordinator: agent id -> {"run": True/False/"conditional", "why"}
    decision: dict                              # Decision Agent (policy.py): label, RCA mode, remediation, rules
    status: Annotated[dict, merge]              # agent id -> Pending / Running / Completed / Skipped / Failed / Partial
    findings: Annotated[dict, merge]            # agent id -> its short, serialisable result
    execution: dict                             # Task Executor: runbook, pre-check, action, verification
    rca: dict                                   # RCA Analyst: the RCA content (with evidence ids)
    validation: dict                            # RCA Validator: checked findings + verdict (gate for the updater)
    update: dict                                # ServiceNow Updater: what was written to ServiceNow and the check
