from pathlib import Path

import pytest

from dagsleuth import extract, signature_of
from dagsleuth.cli import main

FIXTURES = Path(__file__).parent / "fixtures"


def read(name: str) -> str:
    return (FIXTURES / name).read_text(encoding="utf-8")


def test_airflow2_traceback_is_found():
    result = extract(read("airflow2_execution_date.log"))
    assert result.found
    assert result.exception_type == "KeyError"
    assert result.exception_message == "'execution_date'"
    assert result.traceback[0] == "Traceback (most recent call last):"
    assert result.traceback[-1] == "KeyError: 'execution_date'"
    assert result.error_line_number == 6
    assert "Task failed with exception" in result.error_line


def test_airflow3_json_lines_with_error_detail():
    result = extract(read("airflow3_schema_drift.jsonl"))
    assert result.found
    assert result.exception_type == "BadRequest"
    assert "customer_id not found" in result.exception_message
    assert any("orders.py" in line and "line 58" in line for line in result.traceback)


def test_chained_exceptions_keep_both_and_report_the_last():
    result = extract(read("chained.log"))
    assert result.exception_type == "airflow.exceptions.AirflowException"
    joined = "\n".join(result.traceback)
    assert "TimeoutError: timed out after 5 seconds" in joined
    assert "During handling of the above exception" in joined


def test_error_line_without_traceback():
    log = (
        "[2026-12-22T01:00:00+0000] {x.py:1} INFO - start\n"
        "[2026-12-22T01:00:01+0000] {x.py:2} ERROR - Sensor timed out\n"
    )
    result = extract(log)
    assert result.found
    assert result.exception_type is None
    assert result.exception_message == "Sensor timed out"


def test_clean_log_reports_nothing_found():
    result = extract("[2026-12-22T01:00:00+0000] {x.py:1} INFO - all good\n")
    assert not result.found
    assert result.total_lines == 1


def test_empty_log():
    result = extract("")
    assert not result.found
    assert result.total_lines == 0


def test_signature_ignores_values_that_change_between_runs():
    a = signature_of("BadRequest", "job 7f3c2a9e-1b4d-4e8a-9c21-7d4e5f6a8b90 failed at 2026-12-22T02:00:09Z, 3 rows")
    b = signature_of("BadRequest", "job 11111111-2222-3333-4444-555555555555 failed at 2026-12-23T02:00:11Z, 7 rows")
    assert a == b
    assert a != signature_of("KeyError", "job id 1 failed")


def test_tail_and_context_limits():
    log = "\n".join(f"[2026-12-22T01:00:00+0000] {{x.py:1}} INFO - line {i}" for i in range(500))
    log += "\n[2026-12-22T01:00:01+0000] {x.py:2} ERROR - boom"
    result = extract(log, context=2, tail=10)
    assert len(result.tail) == 10
    assert len(result.context) == 3


def test_long_traceback_is_shortened():
    frames = "".join(f'  File "/a/b{i}.py", line {i}, in f{i}\n    call()\n' for i in range(100))
    result = extract(f"Traceback (most recent call last):\n{frames}ValueError: deep", max_traceback=20)
    assert len(result.traceback) == 21
    assert result.traceback[-1] == "ValueError: deep"


@pytest.mark.parametrize("as_json", [False, True])
def test_cli(capsys, as_json):
    args = ["excerpt", str(FIXTURES / "airflow2_execution_date.log")] + (["--json"] if as_json else [])
    assert main(args) == 0
    out = capsys.readouterr().out
    assert "execution_date" in out


def test_cli_exit_code_when_nothing_found(tmp_path):
    log = tmp_path / "ok.log"
    log.write_text("all good\n")
    assert main(["excerpt", str(log)]) == 1


def test_structlog_exception_key_is_read_too():
    line = (
        '{"timestamp":"2026-12-22T02:00:00Z","level":"error","event":"boom",'
        '"exception":[{"exc_type":"ValueError","exc_value":"bad row","frames":[]}]}'
    )
    result = extract(line)
    assert result.exception_type == "ValueError"
    assert result.exception_message == "bad row"


def test_real_airflow_3_4_log_with_a_multi_line_error():
    """A log written by Airflow 3.4.1 itself, for a SQL typo in the demo pipeline."""
    result = extract(read("airflow34_binder_error.log"))
    assert result.exception_type == "BinderException"
    assert 'Referenced column "quantiy" not found' in result.exception_message
    assert "LINE 6:" in result.exception_message
    assert any("/opt/airflow/dags/shop/warehouse.py" in line for line in result.traceback)
    assert any("^^^^" in line for line in result.traceback)
    assert result.error_line_number == 6
