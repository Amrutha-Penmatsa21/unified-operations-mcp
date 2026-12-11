import os

import requests

BASE_URL = os.getenv("SN_BASE_URL", "http://localhost:8092").rstrip("/")
TIMEOUT = int(os.getenv("SN_TIMEOUT", "15"))


class SnowError(Exception):
    """ServiceNow could not be reached or refused the request."""


class SnowClient:
    def __init__(self, base=None, user=None, password=None, timeout=TIMEOUT):
        self.base = (base or BASE_URL).rstrip("/")
        user = user or os.getenv("SN_USER") or os.getenv("SN_MOCK_USER")
        password = password or os.getenv("SN_PASSWORD") or os.getenv("SN_MOCK_PASSWORD")
        self.auth = (user, password) if user else None
        self.timeout = timeout
        self.mock = "localhost" in self.base or "127.0.0.1" in self.base

    def _call(self, method, path, **kw):
        try:
            r = requests.request(method, f"{self.base}/api/now/table/incident{path}", auth=self.auth,
                                 timeout=self.timeout, headers={"Accept": "application/json",
                                                                "X-Mock-User": "IO AI Agent"}, **kw)
        except requests.RequestException as e:
            raise SnowError(f"ServiceNow API not reachable at {self.base} ({type(e).__name__})") from None
        if r.status_code >= 400:
            try:
                detail = r.json().get("detail") or r.text
            except ValueError:
                detail = r.text
            raise SnowError(f"ServiceNow answered HTTP {r.status_code}: {str(detail)[:200]}")
        return r.json().get("result")

    def search(self, query="", limit=100):
        return self._call("GET", "", params={"sysparm_query": query, "sysparm_limit": limit}) or []

    def get(self, sys_id):
        return self._call("GET", f"/{sys_id}")

    def add_work_note(self, sys_id, text):
        return self._call("PATCH", f"/{sys_id}", json={"work_notes": text})

    def set_state(self, sys_id, state):
        """Change the state only (e.g. New -> In Progress). Never used to resolve or close."""
        return self._call("PATCH", f"/{sys_id}", json={"state": state})

    def resolve(self, sys_id, close_code, close_notes):
        return self._call("PATCH", f"/{sys_id}", json={"state": "Resolved", "close_code": close_code,
                                                         "close_notes": close_notes})


def work_notes(rec):
    """The work notes of a record as a list of {id, created_on, created_by, text} (mock format)."""
    notes = (rec or {}).get("work_notes") or []
    return notes if isinstance(notes, list) else [{"id": "", "created_on": "", "created_by": "", "text": str(notes)}]
