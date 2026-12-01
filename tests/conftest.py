import os
import pytest

# The acceptance suite never silently traces workspace data to a cloud service.
os.environ["LANGSMITH_TRACING"] = "false"
os.environ["LANGCHAIN_TRACING_V2"] = "false"

@pytest.fixture
def live_model():
    from langchain_openai import ChatOpenAI
    from dotenv import load_dotenv
    load_dotenv(override=False)
    names = ["LSA_LITELLM_BASE_URL", "LSA_LITELLM_MODEL", "LSA_LITELLM_API_KEY"]
    missing = [n for n in names if not os.environ.get(n)]
    if missing:
        pytest.fail("Live gate requires " + ", ".join(missing) + "; copy .env.example to .env", pytrace=False)
    return ChatOpenAI(base_url=os.environ[names[0]],model=os.environ[names[1]],api_key=os.environ[names[2]],
                      timeout=float(os.getenv("LSA_LITELLM_TIMEOUT","180")),max_retries=0)
