FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates git redis-server \
    && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir redis==8.2.0 pytest==9.2.0 pytest-timeout==2.4.0

# Unmodified upstream, for the regression tests and the pre-upgrade fixture.
RUN git init -q /opt/pristine \
    && cd /opt/pristine \
    && git fetch -q --depth 1 https://github.com/coleifer/huey.git 7ea73730b9b6d413effdd67880970eb3e674974c \
    && git checkout -q FETCH_HEAD \
    && rm -rf .git

COPY . /tests/
RUN mkdir -p /opt/fixtures \
    && PYTHONPATH=/opt/pristine:/tests/hidden PYTHONDONTWRITEBYTECODE=1 \
       python /tests/make_legacy_fixture.py /opt/fixtures/legacy.db

WORKDIR /tests
