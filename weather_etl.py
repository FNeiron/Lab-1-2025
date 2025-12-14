import asyncio
import json
import logging
import os
from datetime import datetime, timedelta
from typing import List, Dict, Any, Optional

import clickhouse_connect
import pandas as pd
import requests
from minio import Minio
from minio.error import S3Error
from prefect import flow, task
from prefect.task_runners import ConcurrentTaskRunner
from telegram import Bot

# Настройка логирования
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Координаты городов
CITIES = {
    "Moscow": {"latitude": 55.7558, "longitude": 37.6173},
    "Samara": {"latitude": 53.1959, "longitude": 50.1002}
}

# Конфигурация
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET = "weather-raw"

CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "clickhouse")
CLICKHOUSE_PORT = int(os.getenv("CLICKHOUSE_PORT", "8123"))
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "default")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "clickhouse")
CLICKHOUSE_DB = os.getenv("CLICKHOUSE_DB", "weather")

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")

# Пороги для алертов
WIND_ALERT_THRESHOLD = 15.0  # м/с
PRECIP_ALERT_THRESHOLD = 10.0  # мм


@task(name="Extract Weather Data", retries=3, retry_delay_seconds=10)
def extract_weather_data(city: str, latitude: float, longitude: float, target_date: str) -> Dict[str, Any]:
    """Извлечение данных о погоде из Open-Meteo API"""
    try:
        url = "https://api.open-meteo.com/v1/forecast"
        params = {
            "latitude": latitude,
            "longitude": longitude,
            "hourly": "temperature_2m,precipitation,wind_speed_10m,wind_direction_10m",
            "timezone": "Europe/Moscow",
            "start_date": target_date,
            "end_date": target_date
        }

        logger.info(f"Fetching weather data for {city} on {target_date}")
        response = requests.get(url, params=params, timeout=30)
        response.raise_for_status()

        data = response.json()
        data["city"] = city
        data["fetch_timestamp"] = datetime.now().isoformat()

        logger.info(f"Successfully fetched data for {city}")
        return data

    except Exception as e:
        logger.error(f"Error fetching data for {city}: {str(e)}")
        raise


@task(name="Save to MinIO")
def save_to_minio(city: str, date: str, data: Dict[str, Any]) -> str:
    """Сохранение сырых данных в MinIO"""
    try:
        # Инициализация клиента MinIO
        client = Minio(
            MINIO_ENDPOINT,
            access_key=MINIO_ACCESS_KEY,
            secret_key=MINIO_SECRET_KEY,
            secure=False
        )

        # Создание бакета если не существует
        if not client.bucket_exists(MINIO_BUCKET):
            client.make_bucket(MINIO_BUCKET)
            logger.info(f"Created bucket: {MINIO_BUCKET}")

        # Формирование ключа объекта
        object_key = f"city={city.lower()}/date={date}/raw.json"

        # Сохранение данных
        json_data = json.dumps(data, indent=2).encode('utf-8')
        from io import BytesIO
        client.put_object(
            MINIO_BUCKET,
            object_key,
            BytesIO(json_data),
            length=len(json_data),
            content_type="application/json"
        )

        logger.info(f"Saved data to MinIO: {object_key}")
        return object_key

    except S3Error as e:
        logger.error(f"MinIO error for {city}: {str(e)}")
        raise
    except Exception as e:
        logger.error(f"Error saving to MinIO for {city}: {str(e)}")
        raise


@task(name="Transform Hourly Data")
def transform_hourly_data(raw_data: Dict[str, Any]) -> pd.DataFrame:
    """Трансформация почасовых данных"""
    try:
        city = raw_data["city"]
        hourly = raw_data["hourly"]

        df = pd.DataFrame({
            "city": city,
            "ts": pd.to_datetime(hourly["time"]),
            "temperature": hourly["temperature_2m"],
            "precipitation": hourly["precipitation"],
            "wind_speed": hourly["wind_speed_10m"],
            "wind_direction": hourly["wind_direction_10m"]
        })

        logger.info(f"Transformed {len(df)} hourly records for {city}")
        return df

    except Exception as e:
        logger.error(f"Error transforming hourly data: {str(e)}")
        raise


@task(name="Transform Daily Data")
def transform_daily_data(hourly_df: pd.DataFrame) -> pd.DataFrame:
    """Агрегация дневных данных"""
    try:
        city = hourly_df["city"].iloc[0]
        date = hourly_df["ts"].dt.date.iloc[0]

        daily_data = {
            "city": city,
            "date": date,
            "temp_min": hourly_df["temperature"].min(),
            "temp_max": hourly_df["temperature"].max(),
            "temp_avg": hourly_df["temperature"].mean(),
            "precipitation_sum": hourly_df["precipitation"].sum()
        }

        df = pd.DataFrame([daily_data])
        logger.info(f"Aggregated daily data for {city}")
        return df

    except Exception as e:
        logger.error(f"Error transforming daily data: {str(e)}")
        raise


@task(name="Load to ClickHouse")
def load_to_clickhouse(hourly_df: pd.DataFrame, daily_df: pd.DataFrame):
    """Загрузка данных в ClickHouse"""
    try:
        client = clickhouse_connect.get_client(
            host=CLICKHOUSE_HOST,
            port=CLICKHOUSE_PORT,
            username=CLICKHOUSE_USER,
            password=CLICKHOUSE_PASSWORD,
            database=CLICKHOUSE_DB
        )

        # Загрузка почасовых данных
        client.insert_df(
            "weather_hourly",
            hourly_df,
            column_names=["city", "ts", "temperature", "precipitation", "wind_speed", "wind_direction"]
        )
        logger.info(f"Loaded {len(hourly_df)} hourly records to ClickHouse")

        # Загрузка дневных данных
        client.insert_df(
            "weather_daily",
            daily_df,
            column_names=["city", "date", "temp_min", "temp_max", "temp_avg", "precipitation_sum"]
        )
        logger.info(f"Loaded {len(daily_df)} daily records to ClickHouse")

    except Exception as e:
        logger.error(f"Error loading to ClickHouse: {str(e)}")
        raise


@task(name="Send Telegram Notification")
def send_telegram_notification(daily_data: List[pd.DataFrame]):
    """Отправка уведомления в Telegram"""
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        logger.warning("Telegram credentials not configured, skipping notification")
        return

    try:
        # Формирование сообщения
        message_lines = ["🌤 *Прогноз погоды на завтра*\n"]

        alerts = []

        for df in daily_data:
            city = df["city"].iloc[0]
            temp_min = df["temp_min"].iloc[0]
            temp_max = df["temp_max"].iloc[0]
            temp_avg = df["temp_avg"].iloc[0]
            precip = df["precipitation_sum"].iloc[0]

            message_lines.append(
                f"*{city}*\n"
                f"🌡 Температура: {temp_min:.1f}°C...{temp_max:.1f}°C (ср. {temp_avg:.1f}°C)\n"
                f"💧 Осадки: {precip:.1f} мм\n"
            )

            # Проверка алертов
            if precip > PRECIP_ALERT_THRESHOLD:
                alerts.append(f"⚠️ {city}: Ожидаются сильные осадки ({precip:.1f} мм)")

        if alerts:
            message_lines.append("\n*⚠️ Предупреждения:*")
            message_lines.extend(alerts)

        message = "\n".join(message_lines)

        # Отправка сообщения
        async def send_message():
            bot = Bot(token=TELEGRAM_BOT_TOKEN)
            await bot.send_message(
                chat_id=TELEGRAM_CHAT_ID,
                text=message,
                parse_mode="Markdown"
            )

        asyncio.run(send_message())
        logger.info("Telegram notification sent successfully")

    except Exception as e:
        logger.error(f"Error sending Telegram notification: {str(e)}")
        # Не поднимаем исключение, чтобы не прерывать flow


@flow(name="Weather ETL Pipeline", task_runner=ConcurrentTaskRunner())
def weather_etl(target_date: Optional[str] = None):
    """Основной ETL flow для погодных данных"""

    # Если дата не указана, берём завтра
    if target_date is None:
        target_date = (datetime.now() + timedelta(days=1)).strftime("%Y-%m-%d")

    logger.info(f"Starting Weather ETL for date: {target_date}")

    all_daily_data = []

    # Обработка каждого города
    for city, coords in CITIES.items():
        try:
            # Extract
            raw_data = extract_weather_data(
                city,
                coords["latitude"],
                coords["longitude"],
                target_date
            )

            # Save to MinIO
            save_to_minio(city, target_date, raw_data)

            # Transform
            hourly_df = transform_hourly_data(raw_data)
            daily_df = transform_daily_data(hourly_df)

            # Load
            load_to_clickhouse(hourly_df, daily_df)

            all_daily_data.append(daily_df)

        except Exception as e:
            logger.error(f"Error processing {city}: {str(e)}")
            continue

    # Send notification
    if all_daily_data:
        send_telegram_notification(all_daily_data)

    logger.info("Weather ETL completed successfully")


if __name__ == "__main__":
    # Запуск flow
    weather_etl()

    weather_etl.serve(
        name="weather-etl-deployment",
        cron="0 17 * * *",  # Каждый день в 17:00 UTC
        tags=["weather", "etl"]
    )
