from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
import pandas as pd
from sqlalchemy import create_engine

# =============================
# Config
# =============================

POSTGRES_CONN = "postgresql://airflow:airflow@postgres:5432/peakbarrel_dw"

default_args = {
    "owner": "peakbarrel",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

# =============================
# Extract Function (Raw Layer)
# =============================

def extract_data():

    print("🚀 Fetching fuel price data...")

    url = "https://storage.data.gov.my/commodities/fuelprice.parquet"
    df = pd.read_parquet(url)

    if 'date' in df.columns:
        df['date'] = pd.to_datetime(df['date'])

    print(f"✅ Data fetched successfully. Rows: {len(df)}")

    engine = create_engine(POSTGRES_CONN)

    with engine.begin() as connection:
        df.to_sql(
            name="raw_fuel_price",
            con=connection,
            if_exists="replace",
            index=False
        )

    print("✅ Raw layer updated: raw_fuel_price")

# =============================
# Transform Function (Clean Layer)
# =============================

def transform_data():

    print("🔄 Starting transform process...")

    engine = create_engine(POSTGRES_CONN)

    with engine.begin() as connection:

        df = pd.read_sql("SELECT * FROM raw_fuel_price", connection)

        # Ensure datetime
        df['date'] = pd.to_datetime(df['date'])

        # Remove duplicates
        df = df.drop_duplicates()

        # Sort data
        df = df.sort_values("date")

        # =============================
        # Feature Engineering
        # =============================

        # ---------- RON95 ----------
        df["ron95_ma7"] = df["ron95"].rolling(window=7).mean()
        df["ron95_lag1"] = df["ron95"].shift(1)
        df["ron95_weekly_change"] = df["ron95"] - df["ron95"].shift(7)
        df["ron95_pct_change"] = df["ron95"].pct_change()

        # ---------- RON97 ----------
        df["ron97_ma7"] = df["ron97"].rolling(window=7).mean()
        df["ron97_lag1"] = df["ron97"].shift(1)
        df["ron97_weekly_change"] = df["ron97"] - df["ron97"].shift(7)
        df["ron97_pct_change"] = df["ron97"].pct_change()

        # ---------- Diesel ----------
        df["diesel_ma7"] = df["diesel"].rolling(window=7).mean()
        df["diesel_lag1"] = df["diesel"].shift(1)
        df["diesel_weekly_change"] = df["diesel"] - df["diesel"].shift(7)
        df["diesel_pct_change"] = df["diesel"].pct_change()

        # Buang row yang ada NaN (akibat rolling & shift)
        df = df.dropna()

        df.to_sql(
            name="clean_fuel_price",
            con=connection,
            if_exists="replace",
            index=False
        )

    print("✅ Clean layer updated: clean_fuel_price")

# =============================
# DAG Definition
# =============================

with DAG(
    dag_id="fuelprice_daily_pipeline",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule="0 0 * * *",   # new syntax (schedule_interval deprecated)
    catchup=False,
    tags=["peakbarrel", "etl"],
) as dag:

    extract_task = PythonOperator(
        task_id="extract_task",
        python_callable=extract_data,
    )

    transform_task = PythonOperator(
        task_id="transform_task",
        python_callable=transform_data,
    )

    forecast_task = BashOperator(
        task_id="forecast_task",
        bash_command="python /opt/airflow/dags/LSTM_forecast_pipeline.py"
    )

    extract_task >> transform_task >> forecast_task