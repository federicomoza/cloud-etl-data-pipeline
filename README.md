# ☁️ Cloud ETL Data Pipeline

> **ES:** Pipeline ETL modular en Python para ingesta de datos climáticos en tiempo real desde la API pública de Open-Meteo, limpieza/validación, carga en almacén SQLite local y exportación opcional a **AWS S3**.  
> **EN:** Modular Python ETL pipeline for ingesting real-time weather data from the public Open-Meteo API, data cleaning/validation, loading into a local SQLite warehouse, and optional **AWS S3** export.

![Python](https://img.shields.io/badge/Python-3.11+-3776AB?style=for-the-badge&logo=python&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-SQLite-4479A1?style=for-the-badge&logo=sqlite&logoColor=white)
![AWS S3](https://img.shields.io/badge/AWS-S3-232F3E?style=for-the-badge&logo=amazonwebservices&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Ready-2496ED?style=for-the-badge&logo=docker&logoColor=white)

---

## 🏗️ Arquitectura / Architecture

```mermaid
flowchart LR
    A["Open-Meteo Public API"] --> B["Extract (Python)"]
    B --> C["Transform & Validate"]
    C --> D["SQLite Data Warehouse"]
    C --> E["AWS S3 Data Lake (Optional)"]
    D --> F["SQL Analytics (analytics.sql)"]
```

## ✨ Características / Features

- **Extract:** Consulta datos meteorológicos en vivo de múltiples ciudades vía Open-Meteo (sin necesidad de API key) + modo `--offline` con datos de muestra para pruebas reproducibles.
- **Transform:** Validación de esquema, conversión de unidades (`°C` a `°F`), clasificación de confort térmico (`Cold`, `Mild`, `Warm`, `Hot`) y timestamps UTC en formato ISO-8601.
- **Load:** Persistencia idempotente en SQLite (`weather_observations`) y carga opcional de snapshots JSON a **AWS S3** con `boto3`.
- **Analytics & CI:** Consultas SQL listas en `analytics.sql`, pruebas unitarias automatizadas y pipeline CI en GitHub Actions.

---

## 🚀 Inicio Rápido / Quickstart

### 1. Ejecutar localmente / Run locally
```bash
# Modo en vivo (consulta Open-Meteo API) / Live mode
python etl_pipeline.py

# Modo offline (sin acceso a internet) / Offline demo mode
python etl_pipeline.py --offline

# Con exportación a AWS S3 / With AWS S3 upload
export AWS_S3_BUCKET=my-weather-data-lake
python etl_pipeline.py --s3-bucket "$AWS_S3_BUCKET"
```

### 2. Ejecutar pruebas / Run tests
```bash
python -m unittest discover -v
```

### 3. Ejecutar con Docker / Run with Docker
```bash
docker build -t cloud-etl-pipeline .
docker run --rm cloud-etl-pipeline python etl_pipeline.py --offline
```

---

## 📂 Estructura / Project Structure

```text
cloud-etl-data-pipeline/
├── etl_pipeline.py          # Core Extract-Transform-Load & SQL analytics runner
├── analytics.sql            # Analytical SQL queries over the warehouse
├── test_etl_pipeline.py     # Unit tests for transform, load, and analytics
├── Dockerfile               # Container image for cloud/batch execution
├── requirements.txt         # Optional AWS SDK (boto3)
└── .github/workflows/ci.yml # Automated CI tests
```

---

## 👤 Autor / Author

**Federico Moza** — Junior Developer · Cloud Engineer · AI Engineer · Data Engineer  
🌐 [federicomoza.github.io](https://federicomoza.github.io) · 🐙 [@federicomoza](https://github.com/federicomoza)
