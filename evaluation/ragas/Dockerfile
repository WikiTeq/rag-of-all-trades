FROM python:3.11-slim

COPY requirements-eval.txt /tmp/requirements-eval.txt
RUN pip install --no-cache-dir -r /tmp/requirements-eval.txt

# The harness is mounted here at run time, so edits need no rebuild.
WORKDIR /eval
