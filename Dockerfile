FROM apache/airflow:3.3.2-python3.12

USER airflow
RUN pip install --no-cache-dir \
    duckdb>=0.9.0 \
    pandas>=2.0.0 \
    sqlalchemy>=2.0.0 \
    psycopg2-binary>=2.9.0 \
    python-dotenv>=1.0.0 \
    pyarrow>=14.0.0 \
    openpyxl>=3.1.0

