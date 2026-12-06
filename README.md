# CINOVA Backend (`cinova-backend`)

Dedicated FastAPI backend service wrapping `moviebox_api` for the CINOVA Android streaming application.

## Run Locally

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe moviebox_api_server.py
```

## Deploy on Render

- **Build Command:** `pip install -r requirements.txt`
- **Start Command:** `uvicorn moviebox_api_server:app --host 0.0.0.0 --port $PORT`
- **Health Check Path:** `/health`

## Keep-Alive (Prevent Render 15-min Free Tier Sleep)

Two options are included:

1. **GitHub Actions (Cloud, automatic every 10 minutes):**
   - Workflow: `.github/workflows/keep-alive.yml`
   - Optionally set repository variable `RENDER_BACKEND_URL` (defaults to `https://cinova-backend.onrender.com`).

2. **Standalone Python Auto-Ping Script:**
   ```bash
   python keep_alive.py --url https://your-service.onrender.com --interval 540
   ```
   Use `--once` to send a single ping and exit.
