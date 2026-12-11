"""Splunk REST API client for asynchronous MCP operations."""

import json
import xml.etree.ElementTree as ET
from typing import Optional, Dict, Any, List

import httpx


class SplunkAPIError(Exception):
    """Custom exception for Splunk API errors."""

    def __init__(
        self,
        message: str,
        status_code: Optional[int] = None,
        details: Optional[dict] = None,
    ):
        self.message = message
        self.status_code = status_code
        self.details = details or {}
        super().__init__(self.message)


class SplunkClient:
    """Asynchronous client for Splunk REST API operations."""

    def __init__(self, config: dict):
        self.config = config

        self.base_url = (
            f"https://{config['splunk_host']}:"
            f"{config['splunk_port']}"
        )

        self._client: Optional[httpx.AsyncClient] = None

    async def __aenter__(self):
        await self.connect()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.disconnect()

    async def connect(self):
        """Initialize authenticated HTTP connection."""

        auth = None
        headers = {}

        if self.config.get("splunk_token"):
            headers["Authorization"] = (
                f"Splunk {self.config['splunk_token']}"
            )

        elif (
            self.config.get("splunk_username")
            and self.config.get("splunk_password")
        ):
            auth = httpx.BasicAuth(
                self.config["splunk_username"],
                self.config["splunk_password"],
            )

        else:
            raise SplunkAPIError(
                "No valid Splunk authentication configured."
            )

        self._client = httpx.AsyncClient(
            base_url=self.base_url,
            auth=auth,
            headers=headers,
            verify=self.config.get("verify_ssl", False),
            timeout=30.0,
        )

    async def disconnect(self):
        """Close the HTTP connection."""

        if self._client:
            await self._client.aclose()
            self._client = None

    def _ensure_connected(self):
        if self._client is None:
            raise SplunkAPIError(
                "Splunk client not connected."
            )

    # ==========================================================
    # RESPONSE PARSING
    # ==========================================================

    def _parse_response(
        self,
        response_text: str,
        output_mode: str = "json",
    ) -> List[Dict[str, Any]]:
        """Parse Splunk responses and always return a list."""

        if not response_text or not response_text.strip():
            return []

        events = []

        if output_mode == "json":

            def collect(data):

                if isinstance(data, list):
                    for item in data:
                        collect(item)
                    return

                if not isinstance(data, dict):
                    return

                results = data.get("results")

                if isinstance(results, list):
                    events.extend(
                        item
                        for item in results
                        if isinstance(item, dict)
                    )

                result = data.get("result")

                if isinstance(result, dict):
                    events.append(result)

                elif isinstance(result, list):
                    events.extend(
                        item
                        for item in result
                        if isinstance(item, dict)
                    )

            try:
                data = json.loads(response_text)
                collect(data)
                return events

            except json.JSONDecodeError:
                pass

            for line in response_text.splitlines():

                if not line.strip():
                    continue

                try:
                    data = json.loads(line)
                    collect(data)

                except json.JSONDecodeError:
                    continue

            return events

        # XML parsing
        try:
            root = ET.fromstring(response_text)

            for result in root.findall(".//result"):

                event = {}

                for field in result.findall("field"):

                    key = field.get("k")
                    value_element = field.find("value/text")

                    value = (
                        value_element.text
                        if value_element is not None
                        else ""
                    )

                    if key:
                        event[key] = value

                events.append(event)

        except ET.ParseError:
            pass

        return events

    # ==========================================================
    # SEARCH OPERATIONS
    # ==========================================================

    @staticmethod
    def _normalize_search(query: str) -> str:
        """Avoid duplicate search prefixes."""

        normalized = query.strip()

        if not normalized:
            raise SplunkAPIError("Search query cannot be empty.")

        if (
            normalized.startswith("|")
            or normalized.lower() == "search"
            or normalized.lower().startswith("search ")
        ):
            return normalized

        return f"search {normalized}"

    async def search_oneshot(
        self,
        query: str,
        earliest_time: str = "-24h",
        latest_time: str = "now",
        max_count: int = 100,
    ) -> List[Dict[str, Any]]:
        """Execute a oneshot search."""

        self._ensure_connected()

        search_query = self._normalize_search(query)

        params = {
            "search": search_query,
            "earliest_time": earliest_time,
            "latest_time": latest_time,
            "count": max_count,
            "output_mode": "json",
        }

        try:
            response = await self._client.post(
                "/services/search/jobs/oneshot",
                data=params,
            )

            response.raise_for_status()

            return self._parse_response(
                response.text,
                "json",
            )

        except httpx.HTTPStatusError as error:
            raise SplunkAPIError(
                "Search failed",
                status_code=error.response.status_code,
                details={"error": error.response.text[:2000]},
            ) from None

        except SplunkAPIError:
            raise

        except Exception as error:
            raise SplunkAPIError(
                f"Search failed: {error}"
            ) from None

    async def search_export(
        self,
        query: str,
        earliest_time: str = "-24h",
        latest_time: str = "now",
        max_count: int = 100,
    ) -> List[Dict[str, Any]]:
        """Execute an export search."""

        self._ensure_connected()

        params = {
            "search": self._normalize_search(query),
            "earliest_time": earliest_time,
            "latest_time": latest_time,
            "output_mode": "json",
        }

        try:
            response = await self._client.post(
                "/services/search/jobs/export",
                data=params,
            )

            response.raise_for_status()

            events = self._parse_response(
                response.text,
                "json",
            )

            if max_count > 0:
                return events[:max_count]

            return events

        except httpx.HTTPStatusError as error:
            raise SplunkAPIError(
                "Export search failed",
                status_code=error.response.status_code,
                details={"error": error.response.text[:2000]},
            ) from None

        except Exception as error:
            raise SplunkAPIError(
                f"Export search failed: {error}"
            ) from None

    # ==========================================================
    # INDEX OPERATIONS
    # ==========================================================

    async def get_indexes(self) -> List[Dict[str, Any]]:
        """Retrieve available Splunk indexes."""

        self._ensure_connected()

        try:
            response = await self._client.get(
                "/services/data/indexes",
                params={
                    "output_mode": "json",
                    "count": 0,
                },
            )

            response.raise_for_status()

            data = response.json()
            indexes = []

            for entry in data.get("entry", []):

                content = entry.get("content") or {}

                indexes.append({
                    "name": entry.get("name"),
                    "datatype": content.get("datatype"),
                    "totalEventCount": content.get(
                        "totalEventCount"
                    ),
                    "currentDBSizeMB": content.get(
                        "currentDBSizeMB"
                    ),
                    "maxDataSize": content.get("maxDataSize"),
                    "maxTotalDataSizeMB": content.get(
                        "maxTotalDataSizeMB"
                    ),
                    "minTime": content.get("minTime"),
                    "maxTime": content.get("maxTime"),
                    "disabled": content.get("disabled"),
                    "frozenTimePeriodInSecs": content.get(
                        "frozenTimePeriodInSecs"
                    ),
                })

            return indexes

        except httpx.HTTPStatusError as error:
            raise SplunkAPIError(
                "Failed to retrieve indexes",
                status_code=error.response.status_code,
                details={"error": error.response.text[:2000]},
            ) from None

        except Exception as error:
            raise SplunkAPIError(
                f"Failed to retrieve indexes: {error}"
            ) from None

    # ==========================================================
    # SAVED SEARCH OPERATIONS
    # ==========================================================

    async def get_saved_searches(self) -> List[Dict[str, Any]]:
        """Retrieve saved searches."""

        self._ensure_connected()

        try:
            response = await self._client.get(
                "/services/saved/searches",
                params={
                    "output_mode": "json",
                    "count": 0,
                },
            )

            response.raise_for_status()

            data = response.json()
            searches = []

            for entry in data.get("entry", []):

                content = entry.get("content") or {}

                searches.append({
                    "name": entry.get("name"),
                    "search": content.get("search"),
                    "description": content.get("description"),
                    "disabled": content.get("disabled"),
                    "is_scheduled": content.get("is_scheduled"),
                    "cron_schedule": content.get("cron_schedule"),
                })

            return searches

        except httpx.HTTPStatusError as error:
            raise SplunkAPIError(
                "Failed to retrieve saved searches",
                status_code=error.response.status_code,
                details={"error": error.response.text[:2000]},
            ) from None

        except Exception as error:
            raise SplunkAPIError(
                f"Failed to retrieve saved searches: {error}"
            ) from None

    async def run_saved_search(
        self,
        search_name: str,
        trigger_actions: bool = False,
    ) -> Dict[str, Any]:
        """Execute a saved search and retrieve results."""

        self._ensure_connected()

        from urllib.parse import quote

        encoded_name = quote(search_name, safe="")

        try:
            response = await self._client.post(
                f"/services/saved/searches/{encoded_name}/dispatch",
                data={
                    "trigger_actions": (
                        "1" if trigger_actions else "0"
                    ),
                    "output_mode": "json",
                },
            )

            response.raise_for_status()

            data = response.json()

            job_id = data.get("sid")

            if not job_id:
                job_id = data.get("entry", [{}])[0].get(
                    "content", {}
                ).get("sid")

            if not job_id:
                raise SplunkAPIError(
                    "Saved search did not return a job ID."
                )

            results_response = await self._client.get(
                f"/services/search/jobs/{quote(job_id, safe='')}/results",
                params={
                    "output_mode": "json",
                    "count": 100,
                },
            )

            results_response.raise_for_status()

            events = self._parse_response(
                results_response.text,
                "json",
            )

            return {
                "search_name": search_name,
                "job_id": job_id,
                "event_count": len(events),
                "events": events,
            }

        except httpx.HTTPStatusError as error:
            raise SplunkAPIError(
                "Failed to run saved search",
                status_code=error.response.status_code,
                details={"error": error.response.text[:2000]},
            ) from None

        except SplunkAPIError:
            raise

        except Exception as error:
            raise SplunkAPIError(
                f"Failed to run saved search: {error}"
            ) from None