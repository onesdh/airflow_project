from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import xmltodict
import pandas as pd
import math
from sqlalchemy import create_engine, text

# 서비스키
SERVICE_KEY = "ht161hVkstcQ2qC%2B2X060Ixh1VsmsLnKVQcx8zk38UuEdQTxBdpPihWQR6%2FUuWl3J2aNMpSI0%2BqvZbDT4GeRhA%3D%3D"

# 파라미터
start_ord = 21
end_ord = 21
table_name = 'bill.bill_info'

# DB 설정
config = {
    "user": "postgres",
    "password": "11223344",
    "host": "postgres_db",
    "port": 5432,
    "database": "postgres"
}

# 엔진 생성
engine = create_engine(
    f"postgresql://{config['user']}:{config['password']}@{config['host']}:{config['port']}/{config['database']}"
)

def fetch_and_upsert_bills():
    def get_total_count(url):
        text = requests.get(url).text
        xml = xmltodict.parse(text)
        return int(xml['response']['body']['totalCount'])
    print('Start')
    # 전체 URL 생성
    base_url = "http://apis.data.go.kr/9710000/BillInfoService2/getBillInfoList?start_ord={}&end_ord={}&ServiceKey={}&pageNo={}&numOfRows=1000"
    full_url = base_url.format(start_ord, end_ord, SERVICE_KEY, 1)
    total_count = get_total_count(full_url)
    div_cnt = math.ceil(total_count / 1000)

    all_df = pd.DataFrame()

    for i in range(1):
        url = base_url.format(start_ord, end_ord, SERVICE_KEY, i+1)
        response = requests.get(url)
        xml = xmltodict.parse(response.text)
        items = xml['response']['body']['items']['item']
        df = pd.DataFrame(items)
        all_df = pd.concat([all_df, df], ignore_index=True)
    print('crawl finish')
    # 컬럼 추가
    all_df['crt_dt'] = datetime.now()
    all_df['crt_by'] = 'system'
    all_df['mod_dt'] = datetime.now()
    all_df['mod_by'] = 'system'

    # 테이블 생성
    with engine.connect() as conn:
        create_table_sql = f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            billId varchar(100) PRIMARY KEY,
            billName varchar(100), 
            billNo varchar(50),
            generalResult varchar(50),
            passGubn varchar(50),
            procDt date,
            procStageCd varchar(50),
            proposerKind varchar(50),
            proposeDt date,
            summary TEXT,
            crt_dt timestamp,
            crt_by varchar(50),
            mod_dt timestamp,
            mod_by varchar(50)
        );
        """
        conn.execute(text(create_table_sql))
        # conn.commit()

    # UPSERT
    with engine.begin() as conn:
        for _, row in all_df.iterrows():
            values_dict = {k: (None if (isinstance(v, float) and math.isnan(v)) else v) for k, v in row.to_dict().items()}
            columns = list(values_dict.keys())
            insert_cols = ", ".join(columns)
            insert_vals = ", ".join([f":{col}" for col in columns])
            update_vals = ", ".join([
                f"{col} = EXCLUDED.{col}" for col in columns
                if col.lower() not in ['billid', 'crt_dt', 'crt_by', 'mod_dt', 'mod_by']
            ])
            upsert_sql = f"""
            INSERT INTO {table_name} ({insert_cols})
            VALUES ({insert_vals})
            ON CONFLICT (billId)
            DO UPDATE SET
                {update_vals},
                mod_dt = EXCLUDED.mod_dt,
                mod_by = EXCLUDED.mod_by;
            """
            conn.execute(text(upsert_sql), values_dict)
            print('upsert finish')
# DAG 정의
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='bill_info_update',
    default_args=default_args,
    description='Update bill info daily at 8 PM KST',
    schedule='0 11 * * *',  # KST 20:00 = UTC 11:00
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['bill', 'update'],
) as dag:
    
    task_fetch_and_upsert = PythonOperator(
        task_id='fetch_and_upsert_bills',
        python_callable=fetch_and_upsert_bills
    )

    task_fetch_and_upsert
