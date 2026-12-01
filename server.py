import os
import json
import time
import base64
import asyncio
from dotenv import load_dotenv

load_dotenv()

from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import Response
from fastapi.staticfiles import StaticFiles
from twilio.twiml.voice_response import VoiceResponse, Connect, Stream, Gather

import database as db
from voice_agent import VoiceSession

app = FastAPI(title="SilentAI Telephony Service")
db.init_db()

SERVER_DOMAIN = os.getenv("SERVER_DOMAIN", "localhost:8000")
MAX_CALL_DURATION = int(os.getenv("MAX_CALL_DURATION_SECONDS", "3600"))
ENABLE_IVR = os.getenv("ENABLE_IVR", "false").lower() == "true"

if os.path.exists("frontend"):
    app.mount("/dashboard", StaticFiles(directory="frontend", html=True), name="frontend")


def build_stream_twiml(caller: str, mode: str, language: str, call_sid: str) -> str:
    vr = VoiceResponse()
    connect = Connect()
    stream = Stream(url=f"wss://{SERVER_DOMAIN}/voice/stream")
    stream.parameter(name="caller", value=caller)
    stream.parameter(name="mode", value=mode)
    stream.parameter(name="language", value=language)
    stream.parameter(name="callSid", value=call_sid)
    connect.append(stream)
    vr.append(connect)
    vr.pause(length=MAX_CALL_DURATION)
    vr.hangup()
    return str(vr)


@app.post("/voice/incoming")
async def handle_incoming_call(request: Request):
    form_data = await request.form()
    caller = form_data.get("From", "anonymous")
    call_sid = form_data.get("CallSid", f"call_{int(time.time())}")

    prefs = db.get_caller_settings(caller)
    mode = prefs["mode"]
    language = prefs["language"]

    if ENABLE_IVR and mode != "silent":
        vr = VoiceResponse()
        gather = Gather(
            num_digits=1,
            action=f"https://{SERVER_DOMAIN}/voice/ivr?caller={caller}&callSid={call_sid}",
            method="POST",
            timeout=4,
        )
        gather.say("Press 1 for silent mode, or press 2 for AI voice chat.")
        vr.append(gather)
        vr.redirect(f"https://{SERVER_DOMAIN}/voice/ivr?caller={caller}&callSid={call_sid}&Digits=2")
        return Response(content=str(vr), media_type="application/xml")

    db.log_call_start(call_sid, caller, mode)
    xml = build_stream_twiml(caller, mode, language, call_sid)
    return Response(content=xml, media_type="application/xml")


@app.post("/voice/ivr")
async def handle_ivr_selection(request: Request):
    form_data = await request.form()
    digits = form_data.get("Digits", "2")
    caller = request.query_params.get("caller", "anonymous")
    call_sid = request.query_params.get("callSid", f"call_{int(time.time())}")

    prefs = db.get_caller_settings(caller)
    selected_mode = "silent" if digits == "1" else "voice"
    db.set_caller_mode(caller, selected_mode, prefs["language"])
    db.log_call_start(call_sid, caller, selected_mode)

    xml = build_stream_twiml(caller, selected_mode, prefs["language"], call_sid)
    return Response(content=xml, media_type="application/xml")


@app.websocket("/voice/stream")
async def voice_media_stream(websocket: WebSocket):
    await websocket.accept()
    stream_sid = None
    call_sid = None
    mode = "silent"
    language = "en-IN"
    start_time = time.time()

    keepalive_task: asyncio.Task | None = None
    voice_session: VoiceSession | None = None

    try:
        while True:
            message = await websocket.receive_text()
            data = json.loads(message)
            event = data.get("event")

            if event == "start":
                start_data = data.get("start", {})
                stream_sid = start_data.get("streamSid")
                call_sid = start_data.get("callSid")
                custom_params = start_data.get("customParameters", {})
                mode = custom_params.get("mode", "silent")
                language = custom_params.get("language", "en-IN")

                if mode == "silent":
                    async def silent_keepalive():
                        silent_frame = base64.b64encode(b"\xff" * 160).decode("utf-8")
                        while True:
                            payload = {
                                "event": "media",
                                "streamSid": stream_sid,
                                "media": {"payload": silent_frame},
                            }
                            await websocket.send_text(json.dumps(payload))
                            await asyncio.sleep(0.02)

                    keepalive_task = asyncio.create_task(silent_keepalive())

                elif mode == "voice":
                    voice_session = VoiceSession(websocket, stream_sid, language=language)
                    await voice_session.start()

            elif event == "media" and mode == "voice" and voice_session:
                raw_mulaw = base64.b64decode(data["media"]["payload"])
                await voice_session.send_caller_audio(raw_mulaw)

            elif event == "stop":
                break

    except WebSocketDisconnect:
        pass
    finally:
        if keepalive_task:
            keepalive_task.cancel()
        if voice_session:
            await voice_session.close()
        duration = int(time.time() - start_time)
        if call_sid:
            db.log_call_end(call_sid, duration)


@app.get("/api/settings")
async def get_settings(caller: str = "default"):
    prefs = db.get_caller_settings(caller)
    return {"caller": caller, **prefs}


@app.post("/api/settings")
async def update_settings(payload: dict):
    caller = payload.get("caller", "default")
    mode = payload.get("mode", "silent")
    lang = payload.get("language", "en-IN")
    db.set_caller_mode(caller, mode, lang)
    return {"status": "success", "caller": caller, "mode": mode, "language": lang}


@app.get("/api/logs")
async def get_logs():
    return db.fetch_logs()
