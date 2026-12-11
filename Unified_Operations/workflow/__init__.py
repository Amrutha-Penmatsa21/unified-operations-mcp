"""
Multi-agent investigation workflow for failed IO orders / ServiceNow incidents (LangGraph + LangChain).

    registry.py   the 10 agents: id, name, responsibility, statuses
    state.py      the shared LangGraph state
    context.py    the run context shared by the agents (evidence, timeline, live status)
    llm.py        llama3.2 on Ollama through LangChain (ChatOllama), with the single agent's safety checks
    graph.py      the LangGraph workflow - run(inv) investigates one failed order
    agents/       one module per agent

Kept import-free on purpose: the dashboard reads workflow.registry without loading LangGraph.
"""
