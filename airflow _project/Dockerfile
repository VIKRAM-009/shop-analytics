# Custom Airflow image: the official image plus this project's extra Python packages.
FROM apache/airflow:3.4.1-python3.12

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt
