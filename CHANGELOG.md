# Changelog

## 0.1.1 (2026-12-23)

- `dagsleuth excerpt` now reads multi-line error messages in Airflow 3 JSON logs, and shows each frame's source line. Checked on a log written by Airflow 3.4.1.

## 0.1.0 (2026-12-23)

- First release: `dagsleuth excerpt` and `dagsleuth.extract()` find the failing part of an Airflow task log, for Airflow 2 text logs and Airflow 3 JSON logs, with a stable error signature.
