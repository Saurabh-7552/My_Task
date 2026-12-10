#!/bin/bash
mkdir -p /logs/verifier
redis-server --daemonize yes --save '' >/dev/null
for _ in $(seq 50); do redis-cli ping >/dev/null 2>&1 && break; sleep 0.1; done
python /tests/grade.py
