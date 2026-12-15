# The default agent: the conversational agent from DADS, in
# dragonflydb/dragonfly-examples, with one change for Claude models (below).
# Its source comes from the named build context `harness` (see docker-compose.yml):
# by default the public example at a pinned commit, or a local checkout through
# HARNESS_CONTEXT. The source is bind-mounted for the copy, so a local checkout's
# .env and virtualenvs never reach the image. No API key goes into the image; it
# comes from this folder's .env at run time.
FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.9.7 /uv /usr/local/bin/uv
RUN apt-get update && apt-get install -y --no-install-recommends git \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app

# CPU-only torch first, so sentence-transformers doesn't pull a CUDA build.
RUN --mount=type=bind,from=harness,target=/src \
    uv pip install --system --no-cache torch --index-url https://download.pytorch.org/whl/cpu \
    && uv pip install --system --no-cache -r /src/conversational-agent/requirements.txt

# Copy the agent, its MCP tool server, the demo data, and the loaders.
RUN --mount=type=bind,from=harness,target=/src \
    cd /src && tar -cf - \
      --exclude='.env' --exclude='venv' --exclude='.venv' --exclude='__pycache__' \
      conversational-agent mcp data \
      dragonfly_client.py load_reviews.py add_embeddings.py build_search_index.py \
    | tar -xf - -C /app

# Claude models reject a forced tool call, so let the model choose on the first round.
# Newer source may read TOOL_CHOICE_FIRST_ROUND instead, which docker-compose.yml sets.
RUN cd conversational-agent && { grep -q TOOL_CHOICE_FIRST_ROUND agent.py \
    || { grep -q 'bind_tools(tools, tool_choice="required"' agent.py \
         && sed -i 's/bind_tools(tools, tool_choice="required"/bind_tools(tools, tool_choice="auto"/' agent.py; }; }

# The agent launches its MCP tool server from mcp/.venv/bin/dfly-mcp.
RUN uv venv mcp/.venv --python /usr/local/bin/python3.12 \
    && uv pip install --python mcp/.venv/bin/python --no-cache torch --index-url https://download.pytorch.org/whl/cpu \
    && uv pip install --python mcp/.venv/bin/python --no-cache ./mcp

# Bake the embedding model into the image so runs don't download it.
RUN python -c "from sentence_transformers import SentenceTransformer as S; S('sentence-transformers/all-mpnet-base-v2')"

COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh
ENTRYPOINT ["/entrypoint.sh"]
