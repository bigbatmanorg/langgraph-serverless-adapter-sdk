"""Native coding tools with explicit write approvals; run against a disposable directory.
uv run python examples/coding_agent.py /path/to/test-workspace 'inspect the project'
"""
import asyncio
import os
from pathlib import Path
import sys
from dotenv import load_dotenv
from deepagents import create_deep_agent
from deepagents.backends import FilesystemBackend
from langchain_openai import ChatOpenAI
from langgraph_serverless_adapter import Adapter

async def main():
    load_dotenv()
    if len(sys.argv) != 3: raise SystemExit(__doc__)
    workspace = Path(sys.argv[1]).resolve(strict=True)
    if not workspace.is_dir(): raise ValueError("workspace must be a directory")
    model = ChatOpenAI(base_url=os.environ["LSA_LITELLM_BASE_URL"], model=os.environ["LSA_LITELLM_MODEL"], api_key=os.environ["LSA_LITELLM_API_KEY"], max_retries=0)
    async with Adapter.open("./adapter-data") as sdk:
        sdk.agents.register("coding",create_deep_agent(model=model,backend=FilesystemBackend(root_dir=workspace,virtual_mode=True),interrupt_on={"write_file":True,"edit_file":True},checkpointer=sdk.checkpointer,store=sdk.store))
        t = await sdk.threads.create("coding",metadata={"workspace":str(workspace)})
        await sdk.runs.invoke(t.id,{"messages":[{"role":"user","content":sys.argv[2]}]})
        state = await sdk.threads.get_state(t.id)
        print("Thread:",t.id)
        print("Pending decisions:",state.interrupts)
        print("Latest message:",state.values["messages"][-1])
        # Deliberately do not automatically approve model-proposed changes.

if __name__ == "__main__": asyncio.run(main())
