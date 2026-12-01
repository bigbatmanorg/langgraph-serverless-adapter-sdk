"""uv run python examples/chat.py [thread-id]"""
import asyncio
from contextlib import aclosing
import os
import sys
from dotenv import load_dotenv
from deepagents import create_deep_agent
from langchain_openai import ChatOpenAI
from langgraph_serverless_adapter import Adapter

async def main():
    load_dotenv()
    model = ChatOpenAI(base_url=os.environ["LSA_LITELLM_BASE_URL"], model=os.environ["LSA_LITELLM_MODEL"], api_key=os.environ["LSA_LITELLM_API_KEY"], max_retries=0)
    async with Adapter.open("./adapter-data") as sdk:
        sdk.agents.register("chat", create_deep_agent(model=model,checkpointer=sdk.checkpointer,store=sdk.store))
        thread = await sdk.threads.get(sys.argv[1]) if len(sys.argv)>1 else await sdk.threads.create("chat")
        print("Thread:",thread.id)
        while True:
            text = await asyncio.to_thread(input, "You> ")
            if not text.strip(): break
            async with aclosing(sdk.runs.stream(thread.id,{"messages":[{"role":"user","content":text}]})) as events:
                async for part in events:
                    if part["type"]=="messages":
                        msg,_ = part["data"]
                        if msg.type == "AIMessageChunk" and isinstance(msg.content,str): print(msg.content,end="",flush=True)
            print()

if __name__ == "__main__": asyncio.run(main())
