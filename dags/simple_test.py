from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "quant_team",
    "depends_on_past": False,
    "start_date": datetime(2025, 9, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="simple_test",
    default_args=default_args,
    schedule=None,  # 手動觸發
    catchup=False,
    tags=["test"],
) as dag:

    def test_ccxt(**ctx):
        try:
            import ccxt
            print("✅ CCXT 套件載入成功")
            
            # 測試 OKX 連線
            exchange = ccxt.okx()
            print("✅ OKX 交易所初始化成功")
            
            return "CCXT 測試通過"
            
        except Exception as e:
            print(f"❌ CCXT 測試失敗: {str(e)}")
            raise

    def test_pandas_ta(**ctx):
        try:
            import pandas as pd
            import pandas_ta as ta
            
            # 創建測試數據
            test_data = pd.Series([100, 101, 102, 103, 104])
            rsi = ta.rsi(test_data, length=3)
            
            print("✅ pandas_ta 套件測試成功")
            print(f"RSI 測試結果: {rsi.dropna().tolist()}")
            
            return "pandas_ta 測試通過"
            
        except Exception as e:
            print(f"❌ pandas_ta 測試失敗: {str(e)}")
            raise

    t1 = PythonOperator(
        task_id="test_ccxt",
        python_callable=test_ccxt,
    )
    
    t2 = PythonOperator(
        task_id="test_pandas_ta",
        python_callable=test_pandas_ta,
    )

    t1 >> t2
