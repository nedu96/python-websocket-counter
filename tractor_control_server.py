import asyncio
import json
import sys
from datetime import datetime
from typing import Set

import ssl
import websockets
from fastapi import FastAPI, Request, WebSocket
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

app = FastAPI()


def log(prefix: str, message: str):
    """Log with timestamp and prefix."""
    timestamp = datetime.now().strftime("%H:%M:%S")
    output = f"[{timestamp}] {prefix} {message}"
    try:
        print(output)
    except UnicodeEncodeError:
        encoding = sys.stdout.encoding or "utf-8"
        safe_output = output.encode(encoding, errors="replace").decode(encoding)
        print(safe_output)


TRACTOR_BASE_URL = "wss://machinely-nonsciatic-hanh.ngrok-free.dev"
tractor_websocket = None
tractor_clients: Set[WebSocket] = set()
tractor_receive_task = None
last_telemetry = None
tractor_connected = False
tractor_connection_message = "Initializing..."


app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
async def health_check():
    return JSONResponse(
        content={
            "status": "ok",
            "backend_running": True,
            "tractor_connected": tractor_connected,
            "frontend_clients": len(tractor_clients),
            "has_telemetry": last_telemetry is not None,
            "tractor_url": TRACTOR_BASE_URL,
        }
    )


async def connect_to_tractor():
    """Connect to the remote tractor WebSocket."""
    global tractor_websocket, tractor_connected, tractor_connection_message

    ssl_context = ssl.create_default_context()
    ssl_context.check_hostname = False
    ssl_context.verify_mode = ssl.CERT_NONE

    try:
        log("[TRACTOR]", f"Connecting to {TRACTOR_BASE_URL}...")
        tractor_websocket = await websockets.connect(
            TRACTOR_BASE_URL,
            ssl=ssl_context,
            ping_interval=20,
            ping_timeout=10,
        )
        tractor_connected = True
        tractor_connection_message = f"Connected to {TRACTOR_BASE_URL}"
        log("[TRACTOR]", f"SUCCESSFULLY CONNECTED to {TRACTOR_BASE_URL}")
        return True
    except Exception as e:
        tractor_connected = False
        tractor_connection_message = f"Unable to connect: {e}"
        log("[TRACTOR]", f"CONNECTION FAILED: {e}")
        return False


async def receive_from_tractor():
    """Receive telemetry from the tractor and broadcast it to frontend clients."""
    global tractor_websocket, last_telemetry, tractor_connected, tractor_connection_message

    connection_failed_count = 0
    max_failures_before_warning = 3
    reconnect_delay = 2

    while True:
        try:
            if not tractor_websocket:
                log("[TRACTOR]", f"Attempting connection (attempt {connection_failed_count + 1})...")
                if await connect_to_tractor():
                    connection_failed_count = 0
                else:
                    connection_failed_count += 1
                    if connection_failed_count >= max_failures_before_warning:
                        log("[TRACTOR]", "Waiting for tractor to become available...")
                    await asyncio.sleep(reconnect_delay)
                    continue

            try:
                data = await tractor_websocket.recv()
                telemetry = json.loads(data)

                if not isinstance(telemetry, dict):
                    log("[TRACTOR]", f"Invalid format (not dict): {type(telemetry)}")
                    continue

                last_telemetry = telemetry

                if not tractor_connected:
                    log("[TRACTOR]", "Data flow restored - telemetry updating")
                    tractor_connected = True
                    tractor_connection_message = f"Connected to {TRACTOR_BASE_URL}"

                connection_failed_count = 0
                speed = telemetry.get("speed", 0)
                heading = telemetry.get("heading", 0)
                lat = telemetry.get("gps_position", {}).get("latitude", 0)

                if tractor_clients:
                    disconnected = set()
                    broadcast_success = 0
                    for client in tractor_clients:
                        try:
                            await client.send_json(telemetry)
                            broadcast_success += 1
                        except Exception as e:
                            log("[CLIENT]", f"Failed to send: {e}")
                            disconnected.add(client)

                    if disconnected:
                        tractor_clients.difference_update(disconnected)

                    log(
                        "[BROADCAST]",
                        f"Speed={speed}km/h | Heading={heading}° | Lat={lat:.6f} | To {broadcast_success} client(s)",
                    )
                else:
                    log("[WARNING]", f"Data from tractor but no connected clients. Speed={speed}km/h")

            except websockets.exceptions.ConnectionClosed:
                tractor_connected = False
                tractor_connection_message = "Tractor connection closed"
                log("[TRACTOR]", "Connection closed - reconnecting in 2s...")
                tractor_websocket = None
                await asyncio.sleep(reconnect_delay)
            except Exception as e:
                connection_failed_count += 1
                if connection_failed_count == max_failures_before_warning:
                    tractor_connected = False
                    tractor_connection_message = f"Error: {e}"
                    log("[TRACTOR]", f"Receive error: {e}")
                await asyncio.sleep(reconnect_delay)

        except Exception as e:
            log("[TRACTOR]", f"Loop error: {e}")
            await asyncio.sleep(reconnect_delay)


@app.on_event("startup")
async def startup_event():
    """Initialize tractor connection on startup."""
    global tractor_receive_task

    log("[STARTUP]", "Backend initializing...")
    log("[STARTUP]", f"Tractor endpoint: {TRACTOR_BASE_URL}")
    log("[STARTUP]", "Starting tractor receiver task...")
    tractor_receive_task = asyncio.create_task(receive_from_tractor())
    log("[STARTUP]", "Server ready for frontend connections on /websocket/tractor")


@app.websocket("/websocket/tractor")
async def websocket_tractor_endpoint(websocket: WebSocket):
    """Relay WebSocket messages between frontend clients and the tractor."""
    client_addr = "unknown"
    try:
        if websocket.client:
            client_addr = f"{websocket.client.host}:{websocket.client.port}"
    except Exception:
        pass

    log("[CLIENT]", f"Connection attempt from {client_addr}")

    try:
        await websocket.accept()
        tractor_clients.add(websocket)
        log("[CLIENT]", f"Accepted from {client_addr}. Total: {len(tractor_clients)}")

        if last_telemetry:
            try:
                await websocket.send_json(last_telemetry)
                log("[CLIENT]", f"Sent initial telemetry to {client_addr}")
            except Exception as e:
                log("[CLIENT]", f"Error sending initial telemetry: {e}")
        else:
            log("[CLIENT]", f"No telemetry yet for {client_addr}")

        while True:
            try:
                data = await asyncio.wait_for(websocket.receive_text(), timeout=0.5)
                command = json.loads(data)
                log("[CLIENT]", f"Command from {client_addr}: {command}")

                if tractor_websocket:
                    try:
                        await tractor_websocket.send(json.dumps(command))
                        log("[TRACTOR]", f"Forwarded command: {command}")
                    except Exception as e:
                        log("[TRACTOR]", f"Failed to forward: {e}")
                else:
                    log("[TRACTOR]", "Not connected - dropping command")
            except asyncio.TimeoutError:
                pass
            except Exception as e:
                log("[CLIENT]", f"Error: {e}")
                break
    except Exception as e:
        log("[CLIENT]", f"Rejected {client_addr}: {e}")


@app.api_route("/ws/tractor", methods=["GET"])
async def websocket_tractor_endpoint_upgrade(request: Request):
    """Compatibility placeholder for older frontend paths."""
    del request
    pass


@app.get("/api/tractor/status")
async def get_tractor_status():
    """Get tractor connection status."""
    log("[HTTP]", "GET /api/tractor/status")
    return JSONResponse(
        content={
            "connected": tractor_connected,
            "message": tractor_connection_message,
            "tractor_url": TRACTOR_BASE_URL,
            "last_telemetry": last_telemetry,
        }
    )


@app.get("/api/tractor/telemetry")
async def get_tractor_telemetry():
    """Return last known telemetry."""
    log("[HTTP]", "GET /api/tractor/telemetry")
    if last_telemetry is None:
        log("[WARNING]", "No telemetry available yet")
        return JSONResponse(content={"status": "empty", "message": "No telemetry yet"}, status_code=204)
    return JSONResponse(content={"status": "ok", "telemetry": last_telemetry})


@app.post("/api/tractor/start")
async def start_tractor_session():
    """HTTP endpoint to start tractor session."""
    command = {"command": "start"}
    log("[HTTP]", f"POST /api/tractor/start - {command}")

    if tractor_websocket:
        try:
            await tractor_websocket.send(json.dumps(command))
            log("[SEND]", "Forwarded start command to tractor")
            return JSONResponse(content={"status": "success", "message": "Tractor started"})
        except Exception as e:
            log("[ERROR]", f"Error sending to tractor: {e}")
            return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)

    log("[WARNING]", "Tractor not connected for start command")
    return JSONResponse(content={"status": "warning", "message": "Tractor not connected"})


@app.post("/api/tractor/stop")
async def stop_tractor_session():
    """HTTP endpoint to stop tractor session."""
    command = {"command": "stop"}
    log("[HTTP]", f"POST /api/tractor/stop - {command}")

    if tractor_websocket:
        try:
            await tractor_websocket.send(json.dumps(command))
            log("[SEND]", "Forwarded stop command to tractor")
            return JSONResponse(content={"status": "success", "message": "Tractor stopped"})
        except Exception as e:
            log("[ERROR]", f"Error sending to tractor: {e}")
            return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)

    log("[WARNING]", "Tractor not connected for stop command")
    return JSONResponse(content={"status": "warning", "message": "Tractor not connected"})


if __name__ == "__main__":
    import uvicorn

    log("[SERVER]", "Starting Tractor Control Server on http://localhost:8765")
    uvicorn.run(app, host="localhost", port=8765)
