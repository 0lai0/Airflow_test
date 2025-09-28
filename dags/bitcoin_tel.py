from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.telegram.operators.telegram import TelegramOperator

default_args = {
    "owner": "quant_team",
    "depends_on_past": False,
    "start_date": datetime(2025,9,1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    "bitcoin_telegram_analysis",
    default_args=default_args,
    schedule="30 * * * *",  # 每5分鐘執行一次（快速測試）
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["crypto","okx","test"],
) as dag:

    def fetch_okx_btc(**ctx):
        import ccxt, pandas as pd
        exchange = ccxt.okx({"timeout":10_000, "enableRateLimit":True})
        ohlcv = exchange.fetch_ohlcv("BTC/USDT","1d",limit=30)
        df = pd.DataFrame(ohlcv,columns=["ts","open","high","low","close","vol"])
        df["timestamp"]=pd.to_datetime(df["ts"],unit="ms")
        df.set_index("timestamp",inplace=True)
        df.to_csv("/opt/airflow/data/okx_btc.csv")
        print("Fetched", len(df), "rows")

    def compute_indicators(**ctx):
        import pandas as pd, pandas_ta as ta, json, os
        path="/opt/airflow/data/okx_btc.csv"
        df=pd.read_csv(path, index_col="timestamp", parse_dates=True)
        df["rsi"]=ta.rsi(df["close"],length=14)
        df["sma"]=ta.sma(df["close"],length=20)
        bb = ta.bbands(df["close"], length=20, std=2)
        df=pd.concat([df,bb],axis=1)
        last=df.tail(1)
        # 動態欄位
        bbl, bbm, bbu = bb.columns[:3]
        signals={}
        price=last["close"].iloc[0]
        lower=last[bbl].iloc[0]
        upper=last[bbu].iloc[0]
        mid=last[bbm].iloc[0]
        # 1. 布林擴張判斷（順向）
        width = upper-lower
        prev = df.iloc[-2]
        prev_width = prev[bbu] - prev[bbl]
        if width>prev_width*1.2:
            signals["trend"]="squeeze->expansion: TREND-FOLLOW buy"
        else:
            signals["trend"]="no trend signal"
        # 2. 反向
        if price>upper:
            signals["mean_rev"]="price>upper: SELL signal"
        elif price<lower:
            signals["mean_rev"]="price<lower: BUY signal"
        else:
            signals["mean_rev"]="no mean-reversion signal"
        result={
            "date":last.index[0].strftime("%Y-%m-%d"),
            "price":round(price,2),
            "rsi":round(last["rsi"].iloc[0],2),
            "sma":round(last["sma"].iloc[0],2),
            "bb_lower":round(lower,2),
            "bb_mid":round(mid,2),
            "bb_upper":round(upper,2),
            "signals":signals
        }
        with open("/opt/airflow/data/btc_analysis_result.json","w") as f:
            json.dump(result,f,ensure_ascii=False,indent=2)
        print("Result:",result)
        return result

    def generate_report(**ctx):
        import json,os
        p="/opt/airflow/data/btc_analysis_result.json"
        result=json.load(open(p))
        html=f"""
        <h1>BTC Analysis {result['date']}</h1>
        <p>Price: {result['price']}</p>
        <p>RSI(14): {result['rsi']}</p>
        <p>SMA(20): {result['sma']}</p>
        <p>BB Lower: {result['bb_lower']}, Mid: {result['bb_mid']}, Upper: {result['bb_upper']}</p>
        <p>Trend Signal: {result['signals']['trend']}</p>
        <p>MeanRev Signal: {result['signals']['mean_rev']}</p>
        """
        open("/opt/airflow/data/btc_report.html","w").write(html)
        print("HTML report generated")

    t1 = PythonOperator(
        task_id="fetch_okx_btc", python_callable=fetch_okx_btc
    )
    t2 = PythonOperator(
        task_id="compute_indicators", python_callable=compute_indicators
    )
    t3 = PythonOperator(
        task_id="generate_report", python_callable=generate_report
    )

    # Telegram 通知
    t4 = TelegramOperator(
        task_id="notify_telegram",
        telegram_conn_id="telegram_default",
        chat_id="{{ var.value.TELEGRAM_CHAT_ID }}",
        text="""🚀 BTC Strategy {{ ti.xcom_pull(task_ids='compute_indicators')['date'] }}
Price: {{ ti.xcom_pull(task_ids='compute_indicators')['price'] }}
Trend: {{ ti.xcom_pull(task_ids='compute_indicators')['signals']['trend'] }}
MeanRev: {{ ti.xcom_pull(task_ids='compute_indicators')['signals']['mean_rev'] }}
""",
    )


    t1 >> t2 >> t3 >> t4