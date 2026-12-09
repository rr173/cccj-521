FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# redis-py is pinned to a 5.x line compatible with RQ 3.0.1 (redis-py 6/8
# removed keyword arguments that RQ 3.0.1 still passes).
COPY requirements.txt /app/requirements.txt
RUN pip install -r requirements.txt

# The RQ 3.0.1 repository is copied in from the build context and installed
# editable. Build with the repo root as context, e.g.:
#   docker build -f settlement/Dockerfile -t settlement .
# where the context contains both ./rq (the RQ source) and ./settlement.
COPY rq /app/rq
RUN pip install -e /app/rq

COPY settlement /app/settlement
RUN pip install -e /app/settlement

# Data directory for the durable receiver SQLite stores.
RUN mkdir -p /data

ENTRYPOINT ["python", "-m", "settle.runtime.entrypoint"]
