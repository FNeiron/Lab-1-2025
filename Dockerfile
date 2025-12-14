FROM prefecthq/prefect:2-python3.11

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY weather_etl.py .

CMD ["python", "weather_etl.py"]