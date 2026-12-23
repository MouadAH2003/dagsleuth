# DAGSleuth

**An AI on-call engineer for Apache Airflow.** When a DAG run fails, DAGSleuth reads the task logs, the DAG code and the data around the failure, names the root cause with evidence, and proposes a fix as a pull request that a human approves.

> **Status: early development.** Version 0.1.0 ships the first building block, the log pre-processor described below. The agent itself is in development; see the roadmap.

## Why DAGSleuth

- **Works on any Airflow 3 deployment**, local Docker or managed, not one vendor's platform.
- **Read-only by design.** The agent's only write is a pull request; nothing merges, retries or clears a task without a person.
- **Measured, not just demoed.** A failure lab of deliberately broken DAGs scores every version of the agent against a naive baseline.
- **Cheap to run.** Logs are cut down in plain Python before any model sees them.

## Install

```bash
pip install dagsleuth
```

Python 3.11 or newer. The package has no dependencies.

## Find the failing part of a task log

A failed task log can run to thousands of lines. `dagsleuth excerpt` keeps the traceback of the error that ended the task, the lines around the first error, the end of the log, and an error signature that stays the same when the same failure happens again with different timestamps, ids or values.

```bash
dagsleuth excerpt task.log            # plain text
dagsleuth excerpt task.log --json     # for scripts and agents
cat task.log | dagsleuth excerpt -    # from standard input
```

```text
Error: KeyError: 'execution_date'
Signature: aae3ae06183f
First error at line 6 of 16

Traceback:
Traceback (most recent call last):
  ...
  File "/opt/airflow/dags/orders.py", line 37, in build_partition
    partition = context["execution_date"].strftime("%Y%m%d")
KeyError: 'execution_date'
```

It reads both log styles: the plain text lines of Airflow 2 and the JSON lines that Airflow 3 writes, including the traceback details inside them. The command exits with code 1 when it finds no error.

From Python:

```python
from dagsleuth import extract

excerpt = extract(open("task.log").read(), context=5, tail=50)
print(excerpt.exception_type, excerpt.signature)
print(excerpt.render())
```

## Roadmap

| Milestone | What it adds |
| --- | --- |
| M0 Foundation | Airflow 3 in Docker Compose with a demo pipeline; CI |
| M1 Failure lab | Deliberately broken DAGs, each with the expected diagnosis |
| M2 First diagnosis | Read-only Airflow MCP server; ADK agents that investigate and diagnose |
| M3 Scoreboard | Evaluation against a naive baseline, published in this README |
| M4 Fixes with approval | Patch, sandbox checks and a pull request a human approves |
| M5 Google Cloud | Cloud Run, Pub/Sub, Managed Airflow, Terraform |
| M6 Launch | Held-out tests, demo video, full documentation |

## Development

```bash
python -m venv .venv && . .venv/bin/activate
pip install -e ".[dev]"
pytest
ruff check .
```

## License

Apache License 2.0; see [LICENSE](LICENSE) and [NOTICE](NOTICE). The license covers the code; it grants no right to use the DAGSleuth name (section 6).
