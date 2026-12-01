# SilentAI – Universal AI Phone Number & Silent Call Service

Complete backend and dashboard package created for **Vikram Durai**.

## Included Files
- `server.py`: FastAPI webhook, WebSocket media stream handler, IVR option, and REST APIs.
- `voice_agent.py`: Real-time STT (`en-IN` / `ta`), `gemini-2.5-flash` response engine, barge-in handling, and 8 kHz mu-law audio pacing.
- `database.py`: SQLite persistence for caller mode/language preferences and call logs.
- `simulate_call.py`: Local call simulator for testing without a laptop or live telecom line.
- `frontend/index.html`: Control dashboard for toggling Silent Call and AI Voice Chat modes and viewing call logs.
- `.env.example` & `requirements.txt`: Environment template and Python dependencies.

## Quick Run (When You Have a Python Environment or Cloud Shell)
1. Install dependencies: `pip install -r requirements.txt`
2. Copy `.env.example` to `.env` and add API keys.
3. Start server: `uvicorn server:app --host 0.0.0.0 --port 8000 --reload`
4. Run simulator: `python simulate_call.py`
