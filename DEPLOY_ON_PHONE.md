# Deploy Binance AI Monitor V2 from iPhone (free preview)

1. Create/sign in to GitHub: https://github.com
2. Create a **Public** repository named `binance-ai-monitor` (do not add README/license/gitignore).
3. Unzip this package in the iPhone Files app. Upload the extracted files/folders to the repository using GitHub's web UI. The repository root must contain `app.py`, `requirements.txt`, `render.yaml`, `README.md`, and `static/`.
4. Open https://render.com and sign up/sign in. Connect GitHub when prompted.
5. In Render choose **New → Blueprint** and select `binance-ai-monitor`. Confirm the plan is **Free** and apply.
6. Alternatively create **New → Web Service** from the repository with:
   - Root Directory: blank
   - Runtime: Python
   - Build Command: `pip install -r requirements.txt`
   - Start Command: `uvicorn app:app --host 0.0.0.0 --port $PORT`
   - Instance Type: Free
7. Wait for deploy to finish and open the `https://<service-name>.onrender.com` URL in iPhone Safari.

Notes:
- Render Free services sleep after 15 minutes without inbound HTTP/WebSocket messages and may take about a minute to wake.
- No Binance API key is needed; the app reads public market data only.
- No account connection or real order placement is implemented.
- The current scanner polls three candle intervals for every active USDT perpetual symbol every five minutes. This can generate many outbound requests and may be rate-limited; monitor Render logs. It is not yet optimized for dependable full-market production use.
- Treat signals as experimental until live network behavior, rate limits, and strategy calculations have been validated.
