FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates git redis-server \
    && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir redis==8.2.0 pytest==9.2.0

# coleifer/huey (MIT) at a pinned commit, re-initialised as a one-commit repo.
RUN git init -q /app/huey \
    && cd /app/huey \
    && git fetch -q --depth 1 https://github.com/coleifer/huey.git 7ea73730b9b6d413effdd67880970eb3e674974c \
    && git checkout -q FETCH_HEAD \
    && rm -rf .git .github \
    && git init -q -b main \
    && git add -A \
    && git -c user.name=maintainers -c user.email=maintainers@example.invalid commit -qm "Baseline for HQ-212"

COPY workplace-cli /usr/local/bin/workplace
RUN chmod 0755 /usr/local/bin/workplace

ENV PYTHONPATH=/app/huey PYTHONDONTWRITEBYTECODE=1
WORKDIR /app/huey
