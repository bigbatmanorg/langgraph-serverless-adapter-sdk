"""Deep Agents on a real OpenAI-compatible gateway (for example LiteLLM), streamed.

    export LSA_LITELLM_BASE_URL=http://127.0.0.1:4000/v1 LSA_LITELLM_MODEL=your-model-alias LSA_LITELLM_API_KEY=your-gateway-key
    python examples/deep_agent.py "Say hello in five words." [thread-id]

Needs the extras: `langgraph-serverless-adapter-sdk[deepagents,openai]`. Data goes to ./adapter-data.
"""
import asyncio
from contextlib import aclosing
import os
import sys
from deepagents import create_deep_agent
from langchain_openai import ChatOpenAI
from langgraph_serverless_adapter import Adapter


def build(client, thread):
    # A factory: called for each operation with the thread it is for. The model and its credentials are the
    # application's; the adapter never sees or stores them.
    model = ChatOpenAI(base_url=os.environ["LSA_LITELLM_BASE_URL"], model=os.environ["LSA_LITELLM_MODEL"],
                       api_key=os.environ["LSA_LITELLM_API_KEY"], max_retries=0)
    return create_deep_agent(model=model, checkpointer=client.checkpointer, store=client.store)


async def main(text, thread_id=None, data_dir="./adapter-data"):
    async with Adapter.open(data_dir) as client:
        client.agents.register_factory("chat", lambda thread: build(client, thread), revision={"model": os.environ["LSA_LITELLM_MODEL"]})
        thread = await client.threads.get(thread_id) if thread_id else await client.threads.create("chat")
        async with aclosing(client.runs.stream(thread.id, {"messages": [{"role": "user", "content": text}]})) as parts:
            async for part in parts:                                    # native V2 stream parts, unchanged
                if part["type"] == "messages":
                    message, _metadata = part["data"]
                    if message.type == "AIMessageChunk" and isinstance(message.content, str):
                        print(message.content, end="", flush=True)
        print()
        run = (await client.runs.list(thread_id=thread.id, limit=1))[0]
        print(f"thread {thread.id} | run {run.state} | usage {run.usage}")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        raise SystemExit(__doc__)
    asyncio.run(main(*sys.argv[1:4]))
