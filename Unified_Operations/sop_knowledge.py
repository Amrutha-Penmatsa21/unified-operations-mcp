import re

SOP = [
    {"key": "SNW100", "category": "IO Order Validation failure",
     "patterns": ["SNW100", "No Valid app Instance Id"],
     "example": "SNW100: Unable to plan order: No Valid app Instance Id can be found in SNOW records for request "
                "(OrderId: 7f3a9c42-6b81-4e15-a927-3d8f51c20476)",
     "solution": ["Verify the data and validation/control results.",
                  "Verify that the CSI APPID contains a valid Application Instance ID.",
                  "Verify the ServiceNow API connectivity and confirm that the application instance details can be "
                  "retrieved successfully."],
     "root_cause": ["The order validation failed because a valid appInstanceId could not be identified for the "
                    "corresponding applicationId in the ServiceNow records.",
                    "During order planning, the system validates the application information against the available "
                    "ServiceNow data. Since the required appInstanceId was either missing or invalid, the validation "
                    "could not be completed successfully.",
                    "As a result, the IO order could not proceed with the planning process and returned the SNW100: "
                    "Unable to plan order error."]},
    {"key": "TEMPLATE", "category": "IO Order Validation failure",
     "patterns": ["Template is not found"],
     "example": 'Template is not found with name "rhel8-vm-test" and version "1.0.2". '
                "Please review with another name or version.",
     "solution": ["Before placing the order, the end user must verify that the required template name and version "
                  "already exist.",
                  "If the required template is not available, create a new template with the appropriate version.",
                  "Once created, use the newly created template to proceed with the order placement."],
     "root_cause": ["The end user attempted to place the order using a template name and version (as given in the "
                    "error message).",
                    "The specified template name and version combination does not exist in the IO database.",
                    "During order validation, the system could not find a matching template for the provided name and "
                    "version.",
                    "As a result, the template validation failed and the order could not proceed further, resulting in "
                    "the IO Order Validation failure."]},
    {"key": "VRAA100", "category": "VM - creation failure",
     "patterns": ["VRAA100", "VRA deployment status failed"],
     "example": "VRAA100: VRA deployment status failed, VRA deployment Id b7502d69-1c84-4f3a-a625-8e91d04753bc with "
                "subscription: Auto cloud with error: resolve ticket WS148023177, resolve status: IN_PROGRESS, loop:60",
     "solution": ["Verify the input data and validation/control results.",
                  "Review the execution logs for detailed error information.",
                  "Sign in to vRA and verify the workflow logs for the specified workflow/deployment ID.",
                  "For Auto Cloud-related errors, verify the CMP order status and related IT workflow steps."],
     "root_cause": ["The probable root cause is that CMP took longer than expected to process the order. Additionally, during the RESOLVE IT step, the request may have failed due to a timeout while connecting to the SailPoint system. This delay prevented CMP from completing the order within the configured retry window, ultimately causing the VM deployment to fail."],
     "root_cause_sample": True},
    {"key": "HOST", "category": "Ansible - host/inventory issue",
     "patterns": ["not connected to execution Ansible", "Server is not present", "Server/Host"],
     "example": "Server/Host is not connected to execution Ansible Automation",
     "solution": ["Verify whether the server is active or decommissioned.",
                  "Verify that the server contains the required IO FID for Ansible Automation execution.",
                  "Confirm that the required host/inventory information is available for the automation request."],
     "root_cause": ["The required server/host was not properly available in the Ansible Automation inventory, "
                    "potentially due to an inactive or decommissioned server or missing IO FID.",
                    "As a result, Ansible Automation could not identify or connect to the target host, causing the "
                    "automation execution to fail."]},
    {"key": "ANSIBLE_TASK", "category": "Ansible - playbook task failure",
     "patterns": ["Ansible Order failed"],
     "example": "ATM100: One or more Ansible Order failed: [36423786]",
     "solution": ["Review the Ansible logs using the associated transaction ID.",
                  "Identify the specific error or failed task in the Ansible execution logs.",
                  "Review the failure details before retrying or troubleshooting the automation request."],
     "root_cause": ["The automation request failed because one or more tasks within the Ansible playbook execution "
                    "were unsuccessful.",
                    "The ATM100 error represents the overall order failure; the specific root cause must be determined "
                    "by reviewing the Ansible execution logs for the transaction/order given in the error message."]},
    {"key": "JOB_TEMPLATE", "category": "Ansible - playbook task failure",
     "patterns": ["Unable to find the JOB template", "Unable to find the Job template"],
     "example": "ATM100: HTTP Error: 404: Unable to find the JOB template rhel_nginx_common_io_stop in AAP Controller",
     "solution": ["Verify whether the specified job template is available in Ansible Tower/AAP Controller.",
                  "Verify that the job template name used in the IO order matches the configured template name.",
                  "If the template is unavailable, verify the relevant automation configuration before resubmitting "
                  "the order."],
     "root_cause": ["IO sent the automation request to the AAP Controller with the job template name given in the "
                    "error message.",
                    "The AAP Controller returned HTTP 404 because no job template with that name exists (it was "
                    "renamed, removed or never created, or it is not visible to the IO service account).",
                    "Without the job template the automation job could not be launched, so the order failed with "
                    "ATM100."],
     "root_cause_sample": True},
    {"key": "DFT100", "category": "IO - Order Validation Failure",
     "patterns": ["DFT100", "Service could not handle request"],
     "example": "DFT100: Unable to plan order: Service could not handle request",
     "solution": ["Verify the application status and configuration in Drift before submitting the order.",
                  "If the application is in devcancelled status, review and correct the application configuration so "
                  "that it is in the appropriate state for order processing.",
                  "Validate that the application details are correctly configured in Drift after the necessary "
                  "changes.",
                  "Once the application is correctly configured and in a valid state, resubmit the order for "
                  "processing."],
     "root_cause": ["The order failed during IO validation because the associated application was in devcancelled "
                    "status and was therefore not in the required state for order processing.",
                    "This prevented the order from being planned successfully, resulting in the DFT100 error."]},
]


def match(message):
    """The SOP entry for an error message, or None when the SOP has no entry for it."""
    text = (message or "").lower()
    for entry in SOP:
        if any(p.lower() in text for p in entry["patterns"]):
            return entry
    return None


def category(message):
    m = match(message)
    if m:
        return m["category"]
    return "Not in SOP" if message else ""


def search(text, limit=3):
    """Simple keyword retrieval for the AI assistant: SOP entries sharing the most words with the question."""
    words = set(re.findall(r"[a-z0-9]{3,}", (text or "").lower()))
    scored = []
    for e in SOP:
        doc = " ".join([e["key"], e["category"], e["example"], " ".join(e["patterns"]), " ".join(e["solution"])])
        score = len(words & set(re.findall(r"[a-z0-9]{3,}", doc.lower())))
        if match(text) is e:
            score += 10
        if score:
            scored.append((score, e))
    return [e for _, e in sorted(scored, key=lambda x: -x[0])[:limit]]


def as_text(entries=None):
    out = []
    for e in entries or SOP:
        steps = " ".join(f"({i}) {s}" for i, s in enumerate(e["solution"], 1))
        out.append(f"- [{e['category']}] error like: {e['example']}\n  Solution: {steps}")
    return "\n".join(out)
