FROM python:3.12-slim
RUN pip install --no-cache-dir duckdb==2.0.1 pyiceberg==0.12.0
RUN python -c "import duckdb;c=duckdb.connect();c.execute('INSTALL iceberg');c.execute('INSTALL avro');print(duckdb.__version__)"
