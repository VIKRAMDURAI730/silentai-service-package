import asyncio
import json
import base64
import httpx
import websockets


async def run_simulated_call(mode: str = "silent", duration_sec: int = 3):
    base_http = "http://localhost:8000"
    base_ws = "ws://localhost:8000/voice/stream"

    async with httpx.AsyncClient() as client:
        await client.post(
            f"{base_http}/api/settings",
            json={"caller": "+919876543210", "mode": mode, "language": "ta-IN"},
        )
        resp = await client.post(
            f"{base_http}/voice/incoming",
            data={"From": "+919876543210", "CallSid": "CA_SIM_001"},
        )
        print("Webhook XML:", resp.text)

    async with websockets.connect(base_ws) as ws:
        await ws.send(
            json.dumps(
                {
                    "event": "start",
                    "start": {
                        "streamSid": "MZ_SIM_001",
                        "callSid": "CA_SIM_001",
                        "customParameters": {
                            "caller": "+919876543210",
                            "mode": mode,
                            "language": "ta-IN",
                        },
                    },
                }
            )
        )

        silent_payload = base64.b64encode(b"\xff" * 160).decode("utf-8")
        end_time = asyncio.get_event_loop().time() + duration_sec
        outbound_count = 0
        inbound_count = 0

        while asyncio.get_event_loop().time() < end_time:
            await ws.send(
                json.dumps(
                    {
                        "event": "media",
                        "streamSid": "MZ_SIM_001",
                        "media": {"payload": silent_payload},
                    }
                )
            )
            outbound_count += 1
            try:
                msg = await asyncio.wait_for(ws.recv(), timeout=0.01)
                parsed = json.loads(msg)
                if parsed.get("event") == "media":
                    inbound_count += 1
            except asyncio.TimeoutError:
                pass
            await asyncio.sleep(0.02)

        await ws.send(json.dumps({"event": "stop"}))
        print(
            f"Simulated '{mode}' call finished | Sent: {outbound_count} | Received media frames: {inbound_count}"
        )


if __name__ == "__main__":
    asyncio.run(run_simulated_call(mode="silent", duration_sec=2))
