"""a2a-delegate: MCP tool `a2a_delegate`, hands a sub-task to a specialist agent over A2A (docs/plan/07, T47).

kagent 1.x has no tool type for a remote A2A agent, so the coordinator calls this tool instead. It sends A2A 1.0
`SendMessage` (JSON-RPC) to the A2A gateway with the coordinator's key, never to the agents directly:
    POST {a2a_url}/<agent>   -> agentgateway -> kagent-controller /agents/kagent/<agent>
Run: uvicorn --factory app.main:build
"""

import asyncio
import logging
import uuid
from contextlib import asynccontextmanager
from typing import Annotated, Literal

import httpx
from fastapi import FastAPI
from pydantic import BaseModel, Field, SecretStr, StringConstraints, ValidationError

from edai_service import EdaiMCPServer, ServiceSettings, ToolFailure, create_app

log = logging.getLogger("a2a_delegate")
RETRY_PAUSE_S = 1.0  # long enough for Substrate to stop using a worker that is being removed

Agent = Annotated[Literal["data-agent", "ml-rag-agent"], Field(
    description="data-agent: customer orders/spend/behaviour and store documents. "
                "ml-rag-agent: probability that a customer buys in the next 7 days, and advice based on it")]
TaskText = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=2000), Field(
    description="The complete sub-task in Vietnamese, with every id it needs: the agent sees nothing else")]


class Settings(ServiceSettings):
    """Settings read from environment variables."""
    a2a_url: str = "http://agentgateway-mcp.agentgateway-system.svc.cluster.local/a2a"
    a2a_key: SecretStr = Field(min_length=1)  # the coordinator's gateway key, from Vault
    a2a_timeout_s: float = Field(default=150, gt=0, le=600)


class Delegation(BaseModel):
    """Answer of the agent the task was delegated to."""
    agent: str
    answer: str = Field(description="The agent's final answer")
    task_id: str = Field(description="A2A task id")


class Part(BaseModel):
    """One content part of an A2A artifact."""
    text: str = ""


class Artifact(BaseModel):
    """A2A artifact made of text parts."""
    parts: list[Part] = []


class Status(BaseModel):
    """A2A task status."""
    state: str


class Task(BaseModel):
    """A2A task returned by the gateway."""
    id: str
    status: Status
    artifacts: list[Artifact] = []


class Result(BaseModel):
    """Result of a JSON-RPC message/send call."""
    task: Task


class Reply(BaseModel):
    """JSON-RPC success. An `error` reply has no `result` and fails validation."""

    result: Result


def final_answer(task: Task) -> str:
    """Last text the agent produced; tool calls and tool results are parts without text."""
    texts = [part.text for artifact in task.artifacts for part in artifact.parts if part.text.strip()]
    return texts[-1] if texts else ""


def build(settings: Settings | None = None) -> FastAPI:
    """Build the FastAPI app with the MCP tool that delegates to an agent through the A2A gateway."""
    settings = settings or Settings()
    state: dict[str, httpx.AsyncClient] = {}
    mcp = EdaiMCPServer("a2a-delegate")

    async def ask(agent: str, text: str) -> Task:
        body = {"jsonrpc": "2.0", "id": "1", "method": "SendMessage", "params": {
            "message": {"messageId": str(uuid.uuid4()), "role": "ROLE_USER", "parts": [{"text": text}]}}}
        reply = await state["client"].post(f"/{agent}", json=body)
        reply.raise_for_status()
        return Reply.model_validate_json(reply.content).result.task

    async def send(agent: str, text: str) -> Task:
        try:
            async with asyncio.timeout(settings.a2a_timeout_s):
                try:
                    return await ask(agent, text)
                except (httpx.HTTPError, ValidationError):
                    # Substrate 1.0.0 does not drain: a scale-down drops the question its worker is answering. Asking again
                    # is safe because the agents only read data.
                    log.warning("A2A call to %s failed, asking once more", agent, exc_info=True)
                    await asyncio.sleep(RETRY_PAUSE_S)
                    return await ask(agent, text)
        except TimeoutError as exc:
            raise ToolFailure("upstream_timeout", f"{agent} did not answer in time") from exc
        except (httpx.HTTPError, ValidationError) as exc:
            log.warning("A2A call to %s failed", agent, exc_info=True)
            raise ToolFailure("upstream_5xx", f"{agent} is unavailable") from exc

    @mcp.tool()
    async def a2a_delegate(agent: Agent, task: TaskText) -> Delegation:
        """Give one sub-task to a specialist agent and return its answer. The agent has its own tools and does not see
        this conversation. If it fails, tell the user that part has no answer; never invent one."""
        done = await send(agent, task)
        answer = final_answer(done)
        if done.status.state != "TASK_STATE_COMPLETED" or not answer:
            log.warning("A2A task %s of %s ended as %s", done.id, agent, done.status.state)
            raise ToolFailure("upstream_5xx", f"{agent} could not finish the task")
        return Delegation(agent=agent, answer=answer, task_id=done.id)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        # No readiness check on the agents: while they are down the pod stays Ready to answer with a typed failure.
        headers = {"Authorization": f"Bearer {settings.a2a_key.get_secret_value()}", "A2A-Version": "1.0"}
        async with httpx.AsyncClient(base_url=settings.a2a_url, headers=headers, timeout=None) as client:
            state["client"] = client
            yield

    return create_app(settings, mcp_server=mcp, lifespan=lifespan)
