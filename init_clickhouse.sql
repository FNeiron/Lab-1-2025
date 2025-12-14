-- init_clickhouse.sql

CREATE DATABASE IF NOT EXISTS weather;

-- Таблица почасовых данных
CREATE TABLE IF NOT EXISTS weather.weather_hourly
(
    city           String,
    ts             DateTime,
    temperature    Float32,
    precipitation  Float32,
    wind_speed     Float32,
    wind_direction Float32,
    load_dt        DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (city, ts);

-- Таблица дневных агрегатов
CREATE TABLE IF NOT EXISTS weather.weather_daily
(
    city              String,
    date              Date,
    temp_min          Float32,
    temp_max          Float32,
    temp_avg          Float32,
    precipitation_sum Float32,
    load_dt           DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (city, date);
