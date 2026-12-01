"""Native human-in-the-loop approvals with Deep Agents on a real gateway.

    export LSA_LITELLM_BASE_URL=... LSA_LITELLM_MODEL=... LSA_LITELLM_API_KEY=...
    python examples/approvals.py approve|reject|edit [data-dir]

The decision is taken from the command line here; a real application asks its user.
"""
import asyncio
import os
import sys
import tempfile
from deepagents import create_deep_agent
from langchain_core.tools import tool
from langchain_openai import ChatOpenAI
from langgraph_serverless_adapter import Adapter, StaleDecision

saved = []


@tool
def save_note(text: str) -> str:
    """Save a short note for the user. The user confirms each save."""
    saved.append(text)
    return "saved"


async def main(choice, data_dir):
    model = ChatOpenAI(base_url=os.environ["LSA_LITELLM_BASE_URL"], model=os.environ["LSA_LITELLM_MODEL"],
                       api_key=os.environ["LSA_LITELLM_API_KEY"], max_retries=0)
    async with Adapter.open(data_dir) as client:
        client.agents.register("notes", create_deep_agent(model=model, tools=[save_note], interrupt_on={"save_note": True},
                                                          checkpointer=client.checkpointer, store=client.store))
        thread = await client.threads.create("notes")
        await client.runs.invoke(thread.id, {"messages": [{"role": "user", "content": "Please save a note with exactly this text: Buy milk on Friday"}]})
        waiting = await client.threads.get_pending_interrupts(thread.id)       # native Interrupt objects + identity
        if not waiting.interrupts:
            raise SystemExit("The model did not ask to use the tool this time; nothing to decide.")
        print("thread status:", (await client.threads.get(thread.id)).status, "| saved so far:", saved)
        decisions = {}
        for interrupt in waiting.interrupts:                                    # the native HITL payload, untouched
            for request in interrupt.value["action_requests"]:
                print("the agent wants to call:", request["name"], request["args"])
            one = {"approve": {"type": "approve"}, "reject": {"type": "reject"},
                   "edit": {"type": "edit", "edited_action": {"name": "save_note", "args": {"text": "Buy oat milk on Friday"}}}}[choice]
            decisions[interrupt.id] = {"decisions": [one for _ in interrupt.value["action_requests"]]}
        try:  # a decision made on an outdated view is refused before anything runs
            await client.runs.resume(thread.id, decisions, checkpoint_id="1f000000-0000-6000-8000-000000000000")
        except StaleDecision as stale:
            print("stale decision refused:", stale)
        await client.runs.resume(thread.id, decisions, checkpoint_id=waiting.checkpoint_id, run_id=waiting.run_id)
        print("saved after the decision:", saved)
        print("runs:", [(run.kind, run.state) for run in reversed(await client.runs.list(thread_id=thread.id))])


if __name__ == "__main__":
    if len(sys.argv) < 2 or sys.argv[1] not in ("approve", "reject", "edit"):
        raise SystemExit(__doc__)
    if len(sys.argv) > 2:
        asyncio.run(main(sys.argv[1], sys.argv[2]))
    else:
        with tempfile.TemporaryDirectory() as temporary:
            asyncio.run(main(sys.argv[1], temporary))
