# 🚲 Vélib Paris - Real-Time ETL Analysis

## 🧩 Project Overview
This project provides a **real-time data analysis** of the Paris Vélib bike-sharing system.  
It automates the process of **extracting**, **transforming**, and **loading (ETL)** open data from the Paris OpenData platform, storing it in a MySQL database, and computing meaningful performance metrics such as **station reliability**, **efficiency**, and **electric bike distribution**.

---

## ⚙️ Architecture

- **Data Source**: Paris OpenData API (`velib-disponibilite-en-temps-reel`)
- **Orchestration**: Apache Airflow (DAG scheduled every 5 minutes)
- **Database**: MySQL (Docker container)
- **Transformation & Analysis**: Python (Pandas, NumPy)
- **Visualization**: Metabase + Custom HTML dashboard

### Data Flow
1. Fetch Vélib station data via OpenData API  
2. Transform data (cleaning, feature engineering, metric calculation)  
3. Load into MySQL tables  
4. Visualize key indicators in Metabase or dashboards

---

## ⚙️ Setup Instructions

### 🧱 Prerequisites
- Docker & Docker Compose
- Python 3.10+
- 8GB RAM minimum

### 🚀 Quick Start
```bash
docker-compose up -d
# Wait 2 minutes for services to start
# Access Airflow: http://localhost:8080 (admin/admin)
# Access Metabase: http://localhost:3000
# Open dashboard: index.html
