"""
The LLM for the agents: llama3.2 on Ollama through LangChain (langchain_ollama.ChatOllama).

ask() keeps the safety rules of the single agent (ai_agent._call / Investigation.ask):
  - the prompt is measured first, so prompt + answer fit the model's context (Ollama would silently drop the start)
  - an answer cut at the length limit is never used: it is asked again with more room
  - the answer must be complete JSON with every required field (the JSON schema is sent to Ollama as 'format')
  - every call is recorded with the agent that made it (time, tokens, seconds) and counts against the budget
Connection problems are raised as requests exceptions, so ai_agent handles them as before ("the AI server could not
be reached - tries again in a few minutes").
"""
import json
import time

import requests

import agent
import ai_agent

try:                                        # LangChain + Ollama (pip install langchain-ollama)
    import httpx
    from langchain_core.messages import AIMessage, HumanMessage, SystemMessage
    from langchain_ollama import ChatOllama
except ImportError as e:                    # noqa: F841 - reported when the workflow starts
    ChatOllama = None
    IMPORT_ERROR = str(e)
else:
    IMPORT_ERROR = ""

def chat_model(schema=None, num_predict=256, timeout=None, tools=None):
    """A LangChain chat model for llama3.2 on the Ollama server (same settings as the single agent)."""
    m = ChatOllama(model=agent.MODEL, base_url=agent.OLLAMA_URL, temperature=0.1, num_predict=num_predict,
                   num_ctx=agent.NUM_CTX, keep_alive=agent.KEEP_ALIVE, format=schema,
                   client_kwargs={"timeout": timeout or agent.TIMEOUT})
    return m.bind_tools(tools) if tools else m


def to_langchain(messages):
    kinds = {"system": SystemMessage, "user": HumanMessage, "assistant": AIMessage}
    return [kinds[m["role"]](content=m["content"]) for m in messages]


def invoke(messages, schema, num_predict, timeout):
    """ONE model call -> (text, metadata). Tests replace this function with a scripted model."""
    try:
        msg = chat_model(schema, num_predict, timeout).invoke(to_langchain(messages))
    except httpx.TimeoutException as e:
        raise requests.exceptions.Timeout(str(e)) from None
    except (httpx.TransportError, ConnectionError) as e:
        raise requests.exceptions.ConnectionError(str(e)) from None
    except Exception as e:                  # noqa: BLE001 - e.g. ollama.ResponseError (model not on the server)
        if type(e).__name__ == "ResponseError":
            raise requests.exceptions.RequestException(f"Ollama: {e}") from None
        raise
    return msg.content, dict(msg.response_metadata or {})


def ask(ctx, agent_id, purpose, messages, schema, num_predict, timeout, required):
    """One recorded model call for an agent -> (data, info). A cut or broken answer is never used: it is asked
    again (a cut one with more room); twice unusable -> ai_agent.BadAnswer."""
    if ChatOllama is None:
        raise RuntimeError(f"LangChain / Ollama packages missing ({IMPORT_ERROR}) - pip install langchain-ollama")
    inv = ctx.inv
    for attempt in (1, 2):
        if ai_agent._room(messages) < num_predict:
            raise ai_agent.OutOfRoom(f"prompt {ai_agent._tokens(messages)} tokens + answer {num_predict} > "
                                     f"{agent.NUM_CTX}")
        with ctx.lock:
            if inv.calls >= ai_agent.MAX_LLM_CALLS:
                raise ai_agent.OutOfBudget(f"{ai_agent.MAX_LLM_CALLS} LLM calls used")
            inv.calls += 1
        t, t0 = ai_agent._now(), time.time()
        ctx.progress(f"{ctx_name(agent_id)}: {agent.MODEL} is {purpose} …")
        text, meta = invoke(messages, schema, num_predict, timeout)
        info = {"seconds": round(time.time() - t0, 1), "prompt_tokens": meta.get("prompt_eval_count"),
                "answer_tokens": meta.get("eval_count"), "load_seconds": round((meta.get("load_duration") or 0) / 1e9, 1),
                "done_reason": meta.get("done_reason") or "stop", "num_predict": num_predict, "agent": agent_id,
                "purpose": purpose, "t": t}
        problem = None
        if info["done_reason"] == "length":
            problem = (f"AI answer reached the length limit ({info['answer_tokens']} tokens) – not used, asked again "
                       f"with more room")
        else:
            try:
                data = json.loads(text or "")
            except ValueError:
                data = None
            if not isinstance(data, dict) or any(k not in data for k in required):
                problem = "AI answer was not complete JSON – not used, asked again"
        with ctx.lock:
            inv.f.llm.append(dict(info, ok=problem is None))
        if problem:
            ctx.event(agent_id, "retry", problem, source="LLM")
            if info["done_reason"] == "length":
                num_predict = min(int(num_predict * 1.7), max(num_predict, ai_agent._room(messages)))
            continue
        if info["load_seconds"] >= 1:
            ctx.event(agent_id, "llm", f"Model {agent.MODEL} loaded on the Ollama server ({info['load_seconds']} s)",
                      source="LLM")
        ctx.event(agent_id, "llm_call", f"LLM {purpose} ({info['seconds']} s)",
                  text=f"LLM call ({agent.MODEL} via LangChain, {info['seconds']} s, {info['prompt_tokens']} prompt "
                       f"tokens, {info['answer_tokens']} answer tokens): {purpose}", source="LLM")
        return data, info
    raise ai_agent.BadAnswer({"purpose": purpose, "agent": agent_id})


def ctx_name(agent_id):
    from . import registry
    return registry.NAME.get(agent_id, "Workflow")


# ------------------------------------------------------------------ tool calling (ServiceNow Updater)
def invoke_tools(messages, tools, num_predict, timeout):
    """ONE tool-calling model call (LangChain messages in, AIMessage out) -> (message, metadata).
    Tests replace this function with a scripted model."""
    try:
        msg = chat_model(None, num_predict, timeout, tools=tools).invoke(messages)
    except httpx.TimeoutException as e:
        raise requests.exceptions.Timeout(str(e)) from None
    except (httpx.TransportError, ConnectionError) as e:
        raise requests.exceptions.ConnectionError(str(e)) from None
    except Exception as e:                  # noqa: BLE001
        if type(e).__name__ == "ResponseError":
            raise requests.exceptions.RequestException(f"Ollama: {e}") from None
        raise
    return msg, dict(msg.response_metadata or {})


def ask_tools(ctx, agent_id, purpose, messages, tools, num_predict, timeout=None):
    """One recorded tool-calling model call for an agent (same budget, room check and record as ask())."""
    if ChatOllama is None:
        raise RuntimeError(f"LangChain / Ollama packages missing ({IMPORT_ERROR}) - pip install langchain-ollama")
    inv = ctx.inv
    plain = [{"content": str(m.content) + str(getattr(m, "tool_calls", "") or "")} for m in messages]
    if ai_agent._room(plain) - 300 * bool(tools) < num_predict:      # tool definitions take room too
        raise ai_agent.OutOfRoom(f"prompt {ai_agent._tokens(plain)} tokens + answer {num_predict} > {agent.NUM_CTX}")
    with ctx.lock:
        if inv.calls >= ai_agent.MAX_LLM_CALLS:
            raise ai_agent.OutOfBudget(f"{ai_agent.MAX_LLM_CALLS} LLM calls used")
        inv.calls += 1
    t, t0 = ai_agent._now(), time.time()
    ctx.progress(f"{ctx_name(agent_id)}: {agent.MODEL} is {purpose} …")
    msg, meta = invoke_tools(messages, tools, num_predict, timeout)
    info = {"seconds": round(time.time() - t0, 1), "prompt_tokens": meta.get("prompt_eval_count"),
            "answer_tokens": meta.get("eval_count"), "load_seconds": round((meta.get("load_duration") or 0) / 1e9, 1),
            "done_reason": meta.get("done_reason") or "stop", "num_predict": num_predict, "agent": agent_id,
            "purpose": purpose, "t": t, "ok": True}
    with ctx.lock:
        inv.f.llm.append(info)
    calls = ", ".join(c["name"] for c in getattr(msg, "tool_calls", None) or []) or "no tool"
    ctx.event(agent_id, "llm_call", f"LLM {purpose} ({info['seconds']} s) – chose: {calls}",
              text=f"LLM call ({agent.MODEL} via LangChain, tools, {info['seconds']} s, {info['prompt_tokens']} prompt "
                   f"tokens, {info['answer_tokens']} answer tokens): {purpose} – chose: {calls}", source="LLM")
    return msg
