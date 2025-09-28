# dags/bitcoin_rsi.py
from datetime import datetime, timedelta
import pandas as pd
import ccxt
import pandas_ta as ta
import json
import os
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "quant_team",
    "depends_on_past": False,
    "start_date": datetime(2025, 9, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="bitcoin_rsi_analysis",
    default_args=default_args,
    schedule="*/5 * * * *",  # 每5分鐘執行一次（快速測試）
    catchup=False,
    max_active_runs=1,          # 同一時間最多一個 Run
    max_active_tasks=1,         # 同一時間最多一個 Task
    tags=["crypto","okx","mvp"],
) as dag:

    def fetch_okx_btc(**ctx):
        try:
            # 1. 從 OKX 拿 BTC/USDT 日線 (最近 30 天)
            exchange = ccxt.okx()
            ohlcv = exchange.fetch_ohlcv("BTC/USDT", "1d", limit=30)
            
            if not ohlcv:
                raise ValueError("No data received from OKX")
                
            df = pd.DataFrame(
                ohlcv,
                columns=["timestamp", "open", "high", "low", "close", "volume"],
            )
            df["timestamp"] = pd.to_datetime(df["timestamp"], unit="ms")
            df.set_index("timestamp", inplace=True)
            
            # 存到共享 volume
            df.to_csv("/opt/airflow/data/okx_btc.csv")
            
            latest_price = df["close"].iloc[-1]
            latest_date = df.index[-1].strftime('%Y-%m-%d')
            
            print(f"成功抓取 {len(df)} 天的 BTC 數據")
            print(f"最新日期: {latest_date}")  
            print(f"最新價格: ${latest_price:,.2f}")
            print("\n最近5天數據:")
            print(df[["open", "high", "low", "close", "volume"]].tail())
            
            return {"latest_price": float(latest_price), "data_points": len(df)}
            
        except Exception as e:
            print(f"抓取 OKX 數據失敗: {str(e)}")
            raise

    def compute_indicators(**ctx):
        import os, json
        import pandas as pd
        import pandas_ta as ta

        csv_path = "/opt/airflow/data/okx_btc.csv"
        if not os.path.exists(csv_path):
            raise FileNotFoundError(f"BTC 數據檔案不存在: {csv_path}")

        df = pd.read_csv(csv_path, index_col="timestamp", parse_dates=True)
        if len(df) < 20:
            print(f"警告: 只有 {len(df)} 天數據，某些指標可能不準確")

        # 計算指標
        df["rsi_14"] = ta.rsi(df["close"], length=14)
        df["sma_20"] = ta.sma(df["close"], length=20)
        bb = ta.bbands(df["close"], length=20, std=2)

        # 動態看一下 bb 的欄位長怎麼命名
        print("🔍 bb.columns =", list(bb.columns))

        df = pd.concat([df, bb], axis=1)
        latest = df.tail(1)
        latest_date = latest.index[0].strftime('%Y-%m-%d')

        # 動態取得欄位名
        col_bbl, col_bbm, col_bbu = bb.columns[:3]

        result = {
            "date": latest_date,
            "price": round(latest["close"].iloc[0], 2),
            "rsi_14": None if pd.isna(latest["rsi_14"].iloc[0]) else round(latest["rsi_14"].iloc[0], 2),
            "sma_20": None if pd.isna(latest["sma_20"].iloc[0]) else round(latest["sma_20"].iloc[0], 2),
            "bb_lower": None if pd.isna(latest[col_bbl].iloc[0]) else round(latest[col_bbl].iloc[0], 2),
            "bb_middle": None if pd.isna(latest[col_bbm].iloc[0]) else round(latest[col_bbm].iloc[0], 2),
            "bb_upper": None if pd.isna(latest[col_bbu].iloc[0]) else round(latest[col_bbu].iloc[0], 2),
        }

        # 日誌輸出
        print("="*40)
        print("最新 BTC 指標結果:", json.dumps(result, ensure_ascii=False))
        print("="*40)

        # 寫入 JSON 供下游使用
        with open("/opt/airflow/data/btc_analysis_result.json", "w") as f:
            json.dump(result, f, indent=2, ensure_ascii=False)

        return result

    def generate_report(**ctx):
        """生成簡單的 HTML 報告"""
        try:
            import json
            import os
            
            # 讀取分析結果
            result_path = "/opt/airflow/data/btc_analysis_result.json"
            if not os.path.exists(result_path):
                print("找不到分析結果檔案")
                return
                
            with open(result_path, "r") as f:
                result = json.load(f)
            
            # 生成簡單的 HTML 報告
            html_content = f"""
            <!DOCTYPE html>
            <html>
            <head>
                <meta charset="UTF-8">
                <title>比特幣技術分析報告</title>
                <style>
                    body {{ font-family: Arial, sans-serif; margin: 40px; }}
                    .header {{ color: #f7931a; text-align: center; }}
                    .result {{ background: #f5f5f5; padding: 20px; border-radius: 10px; }}
                    .price {{ font-size: 2em; color: #27ae60; }}
                    .indicator {{ margin: 10px 0; }}
                </style>
            </head>
            <body>
                <h1 class="header">比特幣技術分析報告</h1>
                <div class="result">
                    <p><strong>📅 分析日期:</strong> {result['date']}</p>
                    <p class="price"><strong>💰 當前價格:</strong> ${result['price']:,}</p>
                    <div class="indicator"><strong>📊 RSI(14):</strong> {result['rsi_14'] or '數據不足'}</div>
                    <div class="indicator"><strong>📈 SMA(20):</strong> ${result['sma_20']:,}</div>
                    <div class="indicator"><strong>🎯 布林通道上軌:</strong> ${result['bb_upper']:,}</div>
                    <div class="indicator"><strong>🎯 布林通道中軌:</strong> ${result['bb_middle']:,}</div>
                    <div class="indicator"><strong>🎯 布林通道下軌:</strong> ${result['bb_lower']:,}</div>
                    <p><small>更新時間: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}</small></p>
                </div>
            </body>
            </html>
            """
            
            # 保存 HTML 報告
            with open("/opt/airflow/data/btc_report.html", "w", encoding="utf-8") as f:
                f.write(html_content)
            
            print("HTML 報告已生成: /opt/airflow/data/btc_report.html")
            
        except Exception as e:
            print(f"生成報告失敗: {str(e)}")

    t1 = PythonOperator(
        task_id="fetch_okx_btc",
        python_callable=fetch_okx_btc,
    )
    t2 = PythonOperator(
        task_id="compute_indicators",
        python_callable=compute_indicators,
    )
    t3 = PythonOperator(
        task_id="generate_report",
        python_callable=generate_report,
    )

    t1 >> t2 >> t3