FROM python:3.12-slim
RUN pip install --no-cache-dir "pyiceberg[pyarrow]==0.12.0"
COPY read.py /read.py
COPY read2.py queries.py /
