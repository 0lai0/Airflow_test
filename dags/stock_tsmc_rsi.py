from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import yfinance as yf
import pandas as pd
import pandas_ta as ta

default_args = {
    "owner": "quant_team",
    "depends_on_past": False,
    "start_date": datetime(2025, 9, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="stock_tsmc_rsi",
    default_args=default_args,
    schedule="30 8 * * 1-5",  # 週一到週五 08:30
    catchup=False,
    tags=["mvp","tsmc"],
) as dag:

    def get_price_data(**ctx):
        try:
            # 抓台積電近 30 個交易日日線（確保 RSI(14) 計算準確）
            df = yf.download("2330.TW", period="30d", interval="1d")
            
            if df.empty:
                raise ValueError("No data fetched from yfinance")
                
            # 存成 CSV（放到 /opt/airflow/data）
            df.to_csv("/opt/airflow/data/2330_price.csv")
            print(f"Fetched {len(df)} days of price data")
            print("Latest price data:\n", df.tail())
            
        except Exception as e:
            print(f"Error fetching price data: {str(e)}")
            raise

    def compute_rsi(**ctx):
        try:
            # 檢查檔案是否存在
            import os
            csv_path = "/opt/airflow/data/2330_price.csv"
            if not os.path.exists(csv_path):
                raise FileNotFoundError(f"Price data file not found: {csv_path}")
                
            # 讀本地 CSV
            df = pd.read_csv(csv_path, index_col="Date", parse_dates=True)
            
            if len(df) < 14:
                print(f"Warning: Only {len(df)} days of data available. RSI(14) may not be accurate.")
            
            # 計算 RSI(14)
            df["rsi_14"] = ta.rsi(df["Close"], length=14)
            rsi_values = df["rsi_14"].dropna()
            
            if len(rsi_values) == 0:
                raise ValueError("Unable to calculate RSI - insufficient data")
                
            latest_rsi = rsi_values.iloc[-1]
            latest_date = rsi_values.index[-1]
            
            print(f"Latest TSMC RSI(14) on {latest_date.strftime('%Y-%m-%d')}: {latest_rsi:.2f}")
            
            # 推到 XCom 供其他任務使用
            return {"date": latest_date.strftime('%Y-%m-%d'), "rsi_14": round(latest_rsi, 2)}
            
        except Exception as e:
            print(f"Error computing RSI: {str(e)}")
            raise

    t1 = PythonOperator(
        task_id="get_price_data",
        python_callable=get_price_data
    )
    t2 = PythonOperator(
        task_id="compute_rsi",
        python_callable=compute_rsi
    )

    t1 >> t2