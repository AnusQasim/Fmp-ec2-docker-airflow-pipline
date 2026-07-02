from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from datetime import datetime
import requests
import json

# Configurations
S3_BUCKET_NAME = "fmp-airflow-bucket" 
STOCKS_LIST = ["AAPL", "TSLA", "META", "GOOGL"]

def extract_multi_fmp_to_s3():
    s3_hook = S3Hook(aws_conn_id='aws_default')
    success_stocks = []
    
    for symbol in STOCKS_LIST:
        print(f"Extracting revenue segmentation data for {symbol}...")
        url = f"https://financialmodelingprep.com/stable/revenue-product-segmentation?symbol={symbol}&apikey=TbxoYRzkergp8hud9KBFDE1qcFe95WOD"
        
        try:
            response = requests.get(url)
            if response.status_code == 200:
                data = response.json()
                if not data:
                    print(f"No data for {symbol}")
                    continue
                
                # File path inside S3
                file_name = f"stage_fmp/{symbol}/{symbol}_revenue_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
                
                s3_hook.load_string(
                    string_data=json.dumps(data),
                    key=file_name,
                    bucket_name=S3_BUCKET_NAME,
                    replace=True
                )
                print(f"Uploaded to S3: {file_name}")
                success_stocks.append(symbol)
        except Exception as e:
            print(f"Error processing {symbol}: {str(e)}")
            
    print(f"Pipeline Execution Completed. Successfully processed: {success_stocks}")

with DAG(
    dag_id='fmp_financial_pipeline',
    start_date=datetime(2026, 6, 30),
    schedule='@daily',
    catchup=False
) as dag:

    extract_task = PythonOperator(
        task_id='extract_fmp_data_to_s3',
        python_callable=extract_multi_fmp_to_s3
    )