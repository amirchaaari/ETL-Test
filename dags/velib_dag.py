
# dags/velib_dag.py
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import pandas as pd
import mysql.connector
import numpy as np

# ---------- MySQL CONFIG ----------
config = {
    'user': os.environ.get("MYSQL_USER", "velib"),
    'password': os.environ.get("MYSQL_PASSWORD", "velib123"),
    'host': os.environ.get("MYSQL_HOST", "mysql"),
    'database': os.environ.get("MYSQL_DATABASE", "velibdb")
}


# ---------- DAG DEFAULT ARGS ----------
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

# ---------- DAG ----------
dag = DAG(
    'velib_dag',
    default_args=default_args,
    description='Vélib ETL + Enhanced Analysis DAG',
    schedule='*/5 * * * *',
    start_date=datetime(2025, 10, 17),
    catchup=False
)

# ---------- CONSTANTS ----------
API_URL = os.environ.get("VELIB_API_URL", "https://opendata.paris.fr/api/records/1.0/search/")
DATASET_ID = os.environ.get("VELIB_DATASET_ID", "velib-disponibilite-en-temps-reel")

# ---------- HELPER FUNCTIONS ----------
def parse_duedate(date_str):
    if date_str:
        dt = datetime.fromisoformat(date_str.replace("Z", "+00:00"))
        return dt.strftime("%Y-%m-%d %H:%M:%S")
    return None

def fetch_all_stations():
    stations = []
    start = 0
    rows = 1000
    while True:
        params = {"dataset": DATASET_ID, "rows": rows, "start": start}
        response = requests.get(API_URL, params=params)
        data = response.json()
        records = data.get("records", [])
        if not records:
            break
        for record in records:
            fields = record["fields"]
            station = {
                "stationcode": fields.get("stationcode"),
                "name": fields.get("name"),
                "nom_arrondissement_communes": fields.get("nom_arrondissement_communes"),
                "capacity": fields.get("capacity"),
                "numbikesavailable": fields.get("numbikesavailable"),
                "numdocksavailable": fields.get("numdocksavailable"),
                "ebike": fields.get("ebike"),
                "mechanical": fields.get("mechanical"),
                "latitude": fields.get("coordonnees_geo", [None, None])[0],
                "longitude": fields.get("coordonnees_geo", [None, None])[1],
                "duedate": parse_duedate(fields.get("duedate")),
            }
            stations.append(station)
        start += len(records)
    return pd.DataFrame(stations)

# ---------- UPDATE DATABASE ----------
def update_database():
    df = fetch_all_stations()
    conn = mysql.connector.connect(**config)
    cursor = conn.cursor()

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS stations (
        stationcode VARCHAR(10) PRIMARY KEY,
        name VARCHAR(255),
        nom_arrondissement_communes VARCHAR(255),
        capacity INT,
        numbikesavailable INT,
        numdocksavailable INT,
        ebike INT,
        mechanical INT,
        latitude DOUBLE,
        longitude DOUBLE,
        duedate DATETIME
    )
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS stations_history (
        id INT AUTO_INCREMENT PRIMARY KEY,
        stationcode VARCHAR(10),
        name VARCHAR(255),
        nom_arrondissement_communes VARCHAR(255),
        capacity INT,
        numbikesavailable INT,
        numdocksavailable INT,
        ebike INT,
        mechanical INT,
        latitude DOUBLE,
        longitude DOUBLE,
        duedate DATETIME,
        timestamp DATETIME DEFAULT CURRENT_TIMESTAMP
    )
    """)

    for _, row in df.iterrows():
        cursor.execute("""
            INSERT INTO stations_history (
                stationcode, name, nom_arrondissement_communes,
                capacity, numbikesavailable, numdocksavailable,
                ebike, mechanical, latitude, longitude, duedate
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, (
            row['stationcode'], row['name'], row['nom_arrondissement_communes'],
            row['capacity'], row['numbikesavailable'], row['numdocksavailable'],
            row['ebike'], row['mechanical'], row['latitude'], row['longitude'], row['duedate']
        ))

    for _, row in df.iterrows():
        cursor.execute("""
            INSERT INTO stations (
                stationcode, name, nom_arrondissement_communes,
                capacity, numbikesavailable, numdocksavailable,
                ebike, mechanical, latitude, longitude, duedate
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                name=VALUES(name),
                nom_arrondissement_communes=VALUES(nom_arrondissement_communes),
                capacity=VALUES(capacity),
                numbikesavailable=VALUES(numbikesavailable),
                numdocksavailable=VALUES(numdocksavailable),
                ebike=VALUES(ebike),
                mechanical=VALUES(mechanical),
                latitude=VALUES(latitude),
                longitude=VALUES(longitude),
                duedate=VALUES(duedate)
        """, (
            row['stationcode'], row['name'], row['nom_arrondissement_communes'],
            row['capacity'], row['numbikesavailable'], row['numdocksavailable'],
            row['ebike'], row['mechanical'], row['latitude'], row['longitude'], row['duedate']
        ))

    conn.commit()
    cursor.close()
    conn.close()
    print(f" Données insérées avec succès ({len(df)} stations)")

# ---------- ORIGINAL ANALYSIS ----------
def analyze_data():
    conn = mysql.connector.connect(**config)
    df = pd.read_sql("SELECT * FROM stations_history", conn)

    if df.empty:
        print("⚠️ No data yet in stations_history.")
        conn.close()
        return

    numeric_cols = ["ebike", "mechanical", "numbikesavailable", "numdocksavailable"]
    df[numeric_cols] = df[numeric_cols].fillna(0)

    df["total_bikes"] = df["ebike"] + df["mechanical"]
    df["electric_ratio"] = np.where(df["total_bikes"] > 0, df["ebike"] / df["total_bikes"], 0)
    df["is_empty"] = ((df["numbikesavailable"] == 0) | (df["numdocksavailable"] == 0)).astype(int)

    df["timestamp"] = pd.to_datetime(df["timestamp"])
    df["hour"] = df["timestamp"].dt.hour

    hourly_avg = df.groupby("hour")["numbikesavailable"].mean().reset_index().fillna(0)
    reliability = df.groupby("stationcode")["is_empty"].mean().reset_index()
    reliability["reliability"] = 1 - reliability["is_empty"]
    reliability = reliability.fillna(0)
    ratio_by_arr = df.groupby("nom_arrondissement_communes")["electric_ratio"].mean().reset_index().fillna(0)

    cursor = conn.cursor()

    cursor.execute("""
        CREATE TABLE IF NOT EXISTS velib_hourly_avg (
            id INT AUTO_INCREMENT PRIMARY KEY,
            hour INT,
            avg_bikes FLOAT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS velib_reliability (
            id INT AUTO_INCREMENT PRIMARY KEY,
            stationcode VARCHAR(50),
            reliability FLOAT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS velib_electric_ratio (
            id INT AUTO_INCREMENT PRIMARY KEY,
            arrondissement VARCHAR(255),
            electric_ratio FLOAT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    cursor.execute("CREATE TABLE IF NOT EXISTS velib_hourly_avg_history LIKE velib_hourly_avg")
    cursor.execute("CREATE TABLE IF NOT EXISTS velib_reliability_history LIKE velib_reliability")
    cursor.execute("CREATE TABLE IF NOT EXISTS velib_electric_ratio_history LIKE velib_electric_ratio")

    cursor.execute("TRUNCATE TABLE velib_hourly_avg")
    cursor.execute("TRUNCATE TABLE velib_reliability")
    cursor.execute("TRUNCATE TABLE velib_electric_ratio")

    for _, row in hourly_avg.iterrows():
        cursor.execute(
            "INSERT INTO velib_hourly_avg (hour, avg_bikes) VALUES (%s, %s)",
            (int(row["hour"]), float(row["numbikesavailable"]))
        )
        cursor.execute(
            "INSERT INTO velib_hourly_avg_history (hour, avg_bikes) VALUES (%s, %s)",
            (int(row["hour"]), float(row["numbikesavailable"]))
        )

    for _, row in reliability.iterrows():
        cursor.execute(
            "INSERT INTO velib_reliability (stationcode, reliability) VALUES (%s, %s)",
            (row["stationcode"], float(row["reliability"]))
        )
        cursor.execute(
            "INSERT INTO velib_reliability_history (stationcode, reliability) VALUES (%s, %s)",
            (row["stationcode"], float(row["reliability"]))
        )

    for _, row in ratio_by_arr.iterrows():
        cursor.execute(
            "INSERT INTO velib_electric_ratio (arrondissement, electric_ratio) VALUES (%s, %s)",
            (row["nom_arrondissement_communes"], float(row["electric_ratio"]))
        )
        cursor.execute(
            "INSERT INTO velib_electric_ratio_history (arrondissement, electric_ratio) VALUES (%s, %s)",
            (row["nom_arrondissement_communes"], float(row["electric_ratio"]))
        )

    conn.commit()
    cursor.close()
    conn.close()
    print(" Analysis completed and stored in separate tables")

# ---------- NEW ANALYSIS: CAPACITY UTILIZATION ----------
def analyze_capacity_utilization():
    """Analyze how well station capacity is utilized"""
    conn = mysql.connector.connect(**config)
    df = pd.read_sql("SELECT * FROM stations_history", conn)
    
    if df.empty:
        print("⚠️ No data in stations_history for capacity analysis")
        conn.close()
        return
    
    df = df.fillna(0)
    df["timestamp"] = pd.to_datetime(df["timestamp"])
    
    df["occupied_capacity"] = df["capacity"] - df["numdocksavailable"]
    df["utilization_rate"] = np.where(
        df["capacity"] > 0,
        (df["occupied_capacity"] / df["capacity"]) * 100,
        0
    )
    df["utilization_rate"] = df["utilization_rate"].clip(0, 100)
    
    utilization = df.groupby(["stationcode", "name", "nom_arrondissement_communes"]).agg({
        "utilization_rate": ["mean", "std", "min", "max"],
        "capacity": "first",
        "latitude": "first",
        "longitude": "first"
    }).reset_index()
    
    utilization.columns = ["_".join(col).strip("_") for col in utilization.columns]
    utilization = utilization.fillna(0)
    
    utilization["efficiency_score"] = utilization["utilization_rate_mean"] / (utilization["utilization_rate_std"] + 1)
    utilization["efficiency_score"] = utilization["efficiency_score"].clip(0, 100)
    
    def classify_station(row):
        avg = row["utilization_rate_mean"]
        std = row["utilization_rate_std"]
        if avg < 30:
            return "under_utilized"
        elif avg > 80:
            return "over_utilized"
        elif std < 15:
            return "stable"
        elif std > 30:
            return "volatile"
        else:
            return "balanced"
    
    utilization["classification"] = utilization.apply(classify_station, axis=1)
    
    cursor = conn.cursor()
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS velib_capacity_utilization (
            id INT AUTO_INCREMENT PRIMARY KEY,
            stationcode VARCHAR(10),
            name VARCHAR(255),
            arrondissement VARCHAR(255),
            capacity INT,
            avg_utilization FLOAT,
            std_utilization FLOAT,
            min_utilization FLOAT,
            max_utilization FLOAT,
            efficiency_score FLOAT,
            classification VARCHAR(50),
            latitude DOUBLE,
            longitude DOUBLE,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    cursor.execute("TRUNCATE TABLE velib_capacity_utilization")
    
    for _, row in utilization.iterrows():
        cursor.execute(
            """INSERT INTO velib_capacity_utilization 
            (stationcode, name, arrondissement, capacity, avg_utilization, std_utilization, 
             min_utilization, max_utilization, efficiency_score, classification, latitude, longitude) 
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
            (row["stationcode"], row["name"], row["nom_arrondissement_communes"],
             int(row["capacity_first"]), float(row["utilization_rate_mean"]), float(row["utilization_rate_std"]),
             float(row["utilization_rate_min"]), float(row["utilization_rate_max"]),
             float(row["efficiency_score"]), row["classification"],
             float(row["latitude_first"]), float(row["longitude_first"]))
        )
    
    conn.commit()
    cursor.close()
    conn.close()
    print(f" Capacity utilization analysis completed - {len(utilization)} stations analyzed")

# ---------- NEW ANALYSIS: STATION CLUSTERING ----------
def analyze_station_clustering():
    """Cluster stations by usage patterns"""
    conn = mysql.connector.connect(**config)
    df = pd.read_sql("SELECT * FROM stations_history", conn)
    
    if df.empty:
        print(" No data in stations_history for clustering")
        conn.close()
        return
    
    df = df.fillna(0)
    df["timestamp"] = pd.to_datetime(df["timestamp"])
    
    features = df.groupby("stationcode").agg({
        "numbikesavailable": ["mean", "std"],
        "numdocksavailable": ["mean", "std"],
        "ebike": "mean",
        "mechanical": "mean",
        "capacity": "first",
        "name": "first",
        "latitude": "first",
        "longitude": "first"
    }).reset_index()
    
    features.columns = ["_".join(col).strip("_") for col in features.columns]
    features = features.fillna(0)
    
    features["volatility"] = features["numbikesavailable_std"]
    features["avg_occupancy"] = features["numbikesavailable_mean"] / features["capacity_first"]
    features["avg_occupancy"] = features["avg_occupancy"].replace([np.inf, -np.inf], 0).fillna(0)
    
    def assign_cluster(row):
        if row["capacity_first"] < 20:
            return "small_station"
        elif row["capacity_first"] > 40:
            if row["volatility"] > 5:
                return "high_traffic_hub"
            else:
                return "stable_large_station"
        else:
            if row["avg_occupancy"] < 0.3:
                return "low_demand"
            elif row["avg_occupancy"] > 0.7:
                return "high_demand"
            else:
                return "balanced_station"
    
    features["cluster"] = features.apply(assign_cluster, axis=1)
    
    cursor = conn.cursor()
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS velib_clusters (
            id INT AUTO_INCREMENT PRIMARY KEY,
            stationcode VARCHAR(10),
            name VARCHAR(255),
            cluster VARCHAR(50),
            capacity INT,
            avg_occupancy FLOAT,
            volatility FLOAT,
            latitude DOUBLE,
            longitude DOUBLE,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    cursor.execute("TRUNCATE TABLE velib_clusters")
    
    for _, row in features.iterrows():
        cursor.execute(
            """INSERT INTO velib_clusters 
            (stationcode, name, cluster, capacity, avg_occupancy, volatility, latitude, longitude) 
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
            (row["stationcode"], row["name_first"], row["cluster"], 
             int(row["capacity_first"]), float(row["avg_occupancy"]), 
             float(row["volatility"]), float(row["latitude_first"]), float(row["longitude_first"]))
        )
    
    conn.commit()
    cursor.close()
    conn.close()
    print(f" Station clustering analysis completed - {len(features)} stations analyzed")

# ---------- TASKS ----------
task_update_mysql = PythonOperator(
    task_id='fetch_and_store_velib',
    python_callable=update_database,
    dag=dag
)

task_analyze = PythonOperator(
    task_id='analyze_velib_data',
    python_callable=analyze_data,
    dag=dag
)

task_utilization = PythonOperator(
    task_id='analyze_capacity_utilization',
    python_callable=analyze_capacity_utilization,
    dag=dag
)

task_clustering = PythonOperator(
    task_id='analyze_station_clustering',
    python_callable=analyze_station_clustering,
    dag=dag
)

# ---------- DAG DEPENDENCIES ----------
task_update_mysql >> task_analyze >> [task_utilization, task_clustering]