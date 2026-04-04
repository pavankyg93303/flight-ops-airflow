import json
import pandas as pd
from pathlib import Path

def run_silver_transform(**context):
    execution_date = context["ds_nodash"]

    bronze_file = context["ti"].xcom_pull(
        key ="bronze_file",
        task_ids = "bronze_ingest"
    )

    if not bronze_file:
        raise ValueError("Bronze file path not found in Xcom")
    
    bronze_path = Path("/opt/airflow/data/bronze")
    silver_path = Path("/opt/airflow/data/silver")
    silver_path.mkdir(parents=True, exist_ok=True)
    
    with open(bronze_file, mode='r') as f:
        rawdata = json.load(f)

    df_raw = pd.DataFrame(rawdata["states"])

    df_raw.columns = [
            "ico24", "callsign", "origin_country", "time_position", "last_contact",
            "longitude", "latitude", "baro_altitude", "on_ground", "velocity",
            "true_track", "vertical_rate", "sensors", "geo_altitude", "squawk", "spi", "position_source"    
            ]
    df = df_raw[["ico24", "origin_country", "velocity", "geo_altitude", "on_ground"]]

    output_file = silver_path / f"silver_flights_{execution_date}.csv"
    df.to_csv(output_file, index=False)

    context["ti"].xcom_push(key="silver_file", value=str(output_file))

