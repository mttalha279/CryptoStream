"""Live WebSocket routes for CryptoStream."""

import asyncio

from fastapi import (
    APIRouter,
    WebSocket,
    WebSocketDisconnect,
)

from starlette.websockets import WebSocketState

from anyio import CancelScope


router = APIRouter()


async def send_events(websocket, queue):

    while True:

        event = await queue.get()

        await asyncio.wait_for(
            websocket.send_json(event),
            timeout=10,
        )


async def receive_messages(websocket):

    while True:

        message = await websocket.receive()

        if message["type"] == "websocket.disconnect":
            return


@router.websocket("/ws/live")
async def live_websocket(websocket: WebSocket):

    manager = websocket.app.state.websocket_manager

    tasks = []

    try:

        queue = await manager.connect(websocket)

        await asyncio.wait_for(
            websocket.send_json({
                "schema_version": 1,
                "event_type": "connection.established",
                "service": "CryptoStream",
            }),
            timeout=10,
        )

        tasks = [
            asyncio.create_task(
                send_events(websocket, queue)
            ),
            asyncio.create_task(
                receive_messages(websocket)
            ),
        ]

        done, pending = await asyncio.wait(
            tasks,
            return_when=asyncio.FIRST_COMPLETED,
        )

        for task in done:

            task.result()

    except (
        WebSocketDisconnect,
        TimeoutError,
        OSError,
        RuntimeError,
    ):

        pass

    finally:

        # Remove the client before any asynchronous
        # cleanup operation can be interrupted.
        manager.disconnect(websocket)

        for task in tasks:

            task.cancel()

        # Protect cleanup from an enclosing
        # AnyIO cancellation scope.
        with CancelScope(shield=True):

            if tasks:

                await asyncio.gather(
                    *tasks,
                    return_exceptions=True,
                )

            # Avoid sending a close message to a
            # client that has already disconnected.
            if (
                websocket.client_state
                == WebSocketState.CONNECTED
                and websocket.application_state
                == WebSocketState.CONNECTED
            ):

                try:

                    await asyncio.wait_for(
                        websocket.close(),
                        timeout=2,
                    )

                except (
                    RuntimeError,
                    WebSocketDisconnect,
                    TimeoutError,
                    OSError,
                ):

                    pass