import os
import json
import base64
import asyncio
import aiohttp
import websockets
from google import genai
from google.genai import types

GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "")
DEEPGRAM_API_KEY = os.getenv("DEEPGRAM_API_KEY", "")
ELEVENLABS_API_KEY = os.getenv("ELEVENLABS_API_KEY", "")

ELEVENLABS_VOICE_EN = os.getenv(
    "ELEVENLABS_VOICE_EN", os.getenv("ELEVENLABS_VOICE_ID", "21m00Tcm4TlvDq8ikWAM")
)
ELEVENLABS_VOICE_TA = os.getenv(
    "ELEVENLABS_VOICE_TA", os.getenv("ELEVENLABS_VOICE_ID", "21m00Tcm4TlvDq8ikWAM")
)
ELEVENLABS_MODEL_ID = os.getenv("ELEVENLABS_MODEL_ID", "eleven_multilingual_v2")

MULAW_FRAME_BYTES = 160
FRAME_INTERVAL_SEC = 0.02

client = genai.Client(api_key=GEMINI_API_KEY) if GEMINI_API_KEY else None

SYSTEM_PROMPT = """
You are SilentAI, a natural, responsive phone assistant speaking over a telephone call.
- Understand and reply fluently in Tamil or English (including Tanglish) based on what the caller speaks.
- Keep spoken answers concise (1 to 2 short sentences) so the caller is never left waiting.
- Output plain spoken words only: no markdown, no bullet points, no emojis, and no code blocks.
"""


class VoiceSession:
    """Manages a real-time AI voice call with 8kHz mu-law audio and barge-in support."""

    def __init__(self, twilio_ws, stream_sid: str, language: str = "en-IN"):
        self.twilio_ws = twilio_ws
        self.stream_sid = stream_sid
        self.language = language
        self.history: list[types.Content] = []
        self.dg_ws = None
        self.http_session: aiohttp.ClientSession | None = None
        self.is_speaking = False
        self.current_turn_task: asyncio.Task | None = None
        self._closed = False

    def _voice_id_for_language(self) -> str:
        if self.language.lower().startswith("ta"):
            return ELEVENLABS_VOICE_TA
        return ELEVENLABS_VOICE_EN

    def _deepgram_language(self) -> str:
        return "ta" if self.language.lower().startswith("ta") else "en-IN"

    async def start(self):
        self.http_session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=20, sock_connect=5, sock_read=15)
        )
        if not DEEPGRAM_API_KEY:
            print(f"[VoiceSession:{self.stream_sid}] DEEPGRAM_API_KEY missing; STT disabled.")
            return

        dg_url = (
            f"wss://api.deepgram.com/v1/listen"
            f"?encoding=mulaw&sample_rate=8000&channels=1"
            f"&language={self._deepgram_language()}&interim_results=true&endpointing=300"
        )
        headers = {"Authorization": f"Token {DEEPGRAM_API_KEY}"}
        self.dg_ws = await websockets.connect(dg_url, additional_headers=headers)
        asyncio.create_task(self._listen_deepgram())

    async def send_caller_audio(self, mulaw_bytes: bytes):
        if self.dg_ws and not self._closed:
            try:
                await self.dg_ws.send(mulaw_bytes)
            except Exception:
                pass

    async def interrupt_ai(self):
        if self.current_turn_task and not self.current_turn_task.done():
            self.current_turn_task.cancel()
        self.is_speaking = False
        if self.stream_sid and not self._closed:
            clear_payload = {"event": "clear", "streamSid": self.stream_sid}
            try:
                await self.twilio_ws.send_text(json.dumps(clear_payload))
            except Exception:
                pass

    async def _listen_deepgram(self):
        try:
            async for raw_msg in self.dg_ws:
                if self._closed:
                    break
                data = json.loads(raw_msg)
                if data.get("type") != "Results":
                    continue

                alt = data.get("channel", {}).get("alternatives", [{}])[0]
                transcript = (alt.get("transcript") or "").strip()
                if not transcript:
                    continue

                if self.is_speaking:
                    await self.interrupt_ai()

                is_final = data.get("is_final", False)
                speech_final = data.get("speech_final", False)

                if is_final and speech_final:
                    self.current_turn_task = asyncio.create_task(
                        self._handle_caller_turn(transcript)
                    )
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            print(f"[VoiceSession:{self.stream_sid}] Deepgram stream error: {exc}")

    async def _handle_caller_turn(self, transcript: str):
        self.history.append(
            types.Content(role="user", parts=[types.Part.from_text(text=transcript)])
        )
        reply_text = await self._generate_gemini_reply()
        if not reply_text:
            return
        self.history.append(
            types.Content(role="model", parts=[types.Part.from_text(text=reply_text)])
        )
        await self._stream_mulaw_speech(reply_text)

    async def _generate_gemini_reply(self) -> str:
        if not client:
            return "Gemini API key is not configured on the server."
        try:
            response = await asyncio.to_thread(
                client.models.generate_content,
                model="gemini-2.5-flash",
                contents=self.history[-10:],
                config=types.GenerateContentConfig(
                    system_instruction=SYSTEM_PROMPT,
                    temperature=0.6,
                    max_output_tokens=120,
                ),
            )
            return (response.text or "").strip() or "Please repeat that."
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            print(f"[VoiceSession:{self.stream_sid}] Gemini error: {exc}")
            return "Sorry, I had trouble generating a response."

    async def _iter_elevenlabs_mulaw_chunks(self, text: str):
        if not ELEVENLABS_API_KEY or not self.http_session:
            fallback_frame = b"\xff" * MULAW_FRAME_BYTES
            est_frames = min(200, max(20, len(text.split()) * 6))
            for _ in range(est_frames):
                yield fallback_frame
            return

        voice_id = self._voice_id_for_language()
        url = (
            f"https://api.elevenlabs.io/v1/text-to-speech/{voice_id}/stream"
            f"?output_format=ulaw_8000"
        )
        headers = {
            "xi-api-key": ELEVENLABS_API_KEY,
            "Content-Type": "application/json",
            "Accept": "application/octet-stream",
        }
        payload = {
            "text": text,
            "model_id": ELEVENLABS_MODEL_ID,
            "voice_settings": {
                "stability": 0.5,
                "similarity_boost": 0.75,
            },
        }

        async with self.http_session.post(url, headers=headers, json=payload) as resp:
            resp.raise_for_status()
            async for chunk in resp.content.iter_any():
                if chunk:
                    yield chunk

    async def _stream_mulaw_speech(self, text: str):
        self.is_speaking = True
        remainder = bytearray()

        try:
            async for raw_chunk in self._iter_elevenlabs_mulaw_chunks(text):
                if self._closed or not self.stream_sid:
                    break
                remainder.extend(raw_chunk)

                while len(remainder) >= MULAW_FRAME_BYTES:
                    frame = bytes(remainder[:MULAW_FRAME_BYTES])
                    del remainder[:MULAW_FRAME_BYTES]
                    msg = {
                        "event": "media",
                        "streamSid": self.stream_sid,
                        "media": {"payload": base64.b64encode(frame).decode("utf-8")},
                    }
                    await self.twilio_ws.send_text(json.dumps(msg))
                    await asyncio.sleep(FRAME_INTERVAL_SEC)

            if remainder and not self._closed and self.stream_sid:
                padded = bytes(remainder).ljust(MULAW_FRAME_BYTES, b"\xff")
                msg = {
                    "event": "media",
                    "streamSid": self.stream_sid,
                    "media": {"payload": base64.b64encode(padded).decode("utf-8")},
                }
                await self.twilio_ws.send_text(json.dumps(msg))
                await asyncio.sleep(FRAME_INTERVAL_SEC)

        except asyncio.CancelledError:
            raise
        except Exception as exc:
            print(f"[VoiceSession:{self.stream_sid}] TTS streaming error: {exc}")
        finally:
            self.is_speaking = False

    async def close(self):
        self._closed = True
        if self.current_turn_task and not self.current_turn_task.done():
            self.current_turn_task.cancel()
        if self.dg_ws:
            try:
                await self.dg_ws.close()
            except Exception:
                pass
        if self.http_session and not self.http_session.closed:
            try:
                await self.http_session.close()
            except Exception:
                pass
