from airflow import DAG
from airflow.providers.smtp.operators.smtp import EmailOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
from datetime import datetime, timedelta
import pandas as pd

RAW_FILE = "/opt/airflow/data/raw/bakery_sales.csv"
CLEANED_FILE = "/opt/airflow/data/processed/cleaned_bakery_sales.csv"
PRODUCT_REVENUE_REPORT = "/opt/airflow/data/reports/product_revenue_bakery_sales.csv"
DAY_REVENUE_REPORT = "/opt/airflow/data/reports/day_revenue_bakery_sales.csv"
MONTH_REVENUE_REPORT = "/opt/airflow/data/reports/month_revenue_bakery_sales.csv"
YEAR_REVENUE_REPORT = "/opt/airflow/data/reports/year_revenue_bakery_sales.csv"

default_args = {
    "owner": "retail_team",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
}

def clean_bakery_data():
    df = pd.read_csv(RAW_FILE)
    df["Quantity"] = pd.to_numeric(df["Quantity"], errors="coerce")
    df["unit_price"] = (
        df["unit_price"]
        .str.replace("€", "", regex=False)
        .str.replace(",", ".", regex=False)
        .str.strip()
        .astype(float)
    )
    if df.isnull().values.any():
        print("There are null values")
        original_tickets = len(df)
        df["Quantity"] = df["Quantity"].fillna(0)
        print(f"Total rows with empty quantity: {len(df[df['Quantity'] == 0])}")
        df = df.dropna(subset=["ticket_number"])
        print(f"Total rows removed: {original_tickets-len(df)}")
    else:
        print("There are no null values")       
    if df.duplicated().values.any():
        cleaned_tickets = len(df)
        print("There are duplicated values")
        df = df.drop_duplicates(keep="last")
        print(f"Total duplicated rows removed: {cleaned_tickets - len(df)}")
    else:
        print("There are no duplicated values")

    df.to_csv(CLEANED_FILE, index=False)

def reports_bakery_data():
    df = pd.read_csv(CLEANED_FILE)

    df["date"] = pd.to_datetime(df["date"])
    df["year"] = df["date"].dt.year
    df["month"] = df["date"].dt.month
    df["day"] = df["date"].dt.day

    df["revenue"] =  df["Quantity"] *  df["unit_price"]
    product_revenue = df.groupby(["article", "year"]).agg(
        total_revenue=("revenue", "sum"),
        total_Quantity=("Quantity", "sum")
    ).reset_index()
    product_revenue = product_revenue[product_revenue["total_revenue"]!=0.0]
    product_revenue = product_revenue.sort_values(by="total_revenue", ascending=False)
    product_revenue.to_csv(PRODUCT_REVENUE_REPORT, index=False)

    day_revenue = df.groupby("date").agg(
        total_revenue=("revenue", "sum"),
        total_Quantity=("Quantity", "sum")
    ).reset_index()
    day_revenue.to_csv(DAY_REVENUE_REPORT, index=False)

    month_revenue = df.groupby(["year", "month"]).agg(
        total_revenue=("revenue", "sum"),
        total_Quantity=("Quantity", "sum")
    ).reset_index()
    month_revenue.to_csv(MONTH_REVENUE_REPORT, index=False)

    year_revenue = df.groupby("year").agg(
        total_revenue=("revenue", "sum"),
        total_Quantity=("Quantity", "sum")
    ).reset_index()
    year_revenue.to_csv(YEAR_REVENUE_REPORT, index=False)

    return "send_email_reports"

with DAG(
    dag_id="bakery_sales_etl_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
) as dag:

    wait_for_file = FileSensor(
        task_id="wait_for_bakery_sales",
        fs_conn_id="fs_default",
        filepath="data/raw/bakery_sales.csv",
        poke_interval=30,
        timeout=300,
        mode="poke"
    )

    clean_validation_task = PythonOperator(
        task_id="clean_validate_bakery_data",
        python_callable=clean_bakery_data
    )

    reporting_task = PythonOperator(
        task_id="reporting_bakery_data",
        python_callable=reports_bakery_data
    )

    send_email = EmailOperator(
        task_id="send_email_reports",
        to="miguel.romera.pascual@gmail.com",
        subject="Reports Bakery Sales",
        html_content="""
            <p>Dear,</p>
            <p>Please, find attached the reports from the bakery sales</p>
        """,
        files=[
            PRODUCT_REVENUE_REPORT,
            DAY_REVENUE_REPORT,
            MONTH_REVENUE_REPORT,
            YEAR_REVENUE_REPORT
        ]
    )
    wait_for_file >> clean_validation_task >> reporting_task >> send_email
