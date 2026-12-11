"""
Unified Operations Shared MCP Client.

Provides:
- MCP server connection
- Tool discovery
- Tool invocation
- Structured response extraction
- Error handling

Designed for standalone validation before agent integration.
"""

import asyncio
import json
import os

from contextlib import asynccontextmanager

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client


class MCPIntegrationError(Exception):
    """Raised when MCP communication or tool execution fails."""


def extract_result(result):
    """Extract a Python value from an MCP tool response."""

    structured = getattr(
        result,
        "structured_content",
        None
    )

    if isinstance(structured, dict):

        return structured.get(
            "result",
            structured
        )

    for item in getattr(result, "content", []):

        if getattr(item, "type", None) != "text":
            continue

        text = getattr(item, "text", "")

        try:
            return json.loads(text)

        except (json.JSONDecodeError, TypeError):
            return {"text": text}

    return {}


class UnifiedMCPClient:

    def __init__(
        self,
        command,
        args,
        environment=None,
        name="MCP Server"
    ):

        self.command = command
        self.args = list(args)

        self.environment = (
            environment
            if environment is not None
            else os.environ.copy()
        )

        self.name = name

    @asynccontextmanager
    async def connect(self):

        parameters = StdioServerParameters(
            command=self.command,
            args=self.args,
            env=self.environment
        )

        async with stdio_client(
            parameters
        ) as (read, write):

            async with ClientSession(
                read,
                write
            ) as session:

                await session.initialize()

                yield session

    async def list_tools(self):

        try:

            async with self.connect() as session:

                response = await session.list_tools()

                return [
                    {
                        "name": tool.name,
                        "description": tool.description,
                        "input_schema": tool.input_schema
                    }
                    for tool in response.tools
                ]

        except Exception as error:

            raise MCPIntegrationError(
                f"{self.name} tool discovery failed: {error}"
            ) from error

    async def call_tool(
        self,
        tool_name,
        arguments=None
    ):

        try:

            async with self.connect() as session:

                response = await session.call_tool(
                    tool_name,
                    arguments=arguments or {}
                )

                data = extract_result(response)

                if getattr(response, "is_error", False):

                    raise MCPIntegrationError(
                        f"{tool_name}: MCP returned an error"
                    )

                if isinstance(data, dict):

                    if data.get("success") is False:

                        raise MCPIntegrationError(
                            str(data.get("error", data))
                        )

                    if "error" in data:

                        raise MCPIntegrationError(
                            str(data["error"])
                        )

                return data

        except MCPIntegrationError:
            raise

        except Exception as error:

            raise MCPIntegrationError(
                f"{self.name}.{tool_name} failed: {error}"
            ) from error

    def call_sync(
        self,
        tool_name,
        arguments=None
    ):

        try:
            asyncio.get_running_loop()

        except RuntimeError:

            return asyncio.run(
                self.call_tool(
                    tool_name,
                    arguments
                )
            )

        raise MCPIntegrationError(
            "An asyncio event loop is already running. "
            "Use await call_tool() instead."
        )


def docker_client(
    image,
    name,
    network=None,
    environment=None,
    mounts=None
):

    args = [
        "run",
        "--rm",
        "-i"
    ]

    if network:

        args.extend([
            "--network",
            network
        ])

    for mount in mounts or []:

        args.extend([
            "--mount",
            str(mount)
        ])

    for key, value in (environment or {}).items():

        args.extend([
            "-e",
            f"{key}={value}"
        ])

    args.append(image)

    return UnifiedMCPClient(
        command="docker",
        args=args,
        environment=os.environ.copy(),
        name=name
    )