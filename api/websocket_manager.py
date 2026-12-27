"""Manage live WebSocket connections."""

import asyncio


class WebSocketManager:

    def __init__(self, queue_size=100):

        self.connections = {}
        self.queue_size = queue_size

    async def connect(self, websocket):

        await websocket.accept()

        queue = asyncio.Queue(
            maxsize=self.queue_size
        )

        self.connections[websocket] = queue

        print(
            f"[WEBSOCKET CONNECTED] "
            f"Clients: {self.connection_count}",
            flush=True,
        )

        return queue

    def disconnect(self, websocket):

        if websocket in self.connections:

            self.connections.pop(websocket)

            print(
                f"[WEBSOCKET DISCONNECTED] "
                f"Clients: {self.connection_count}",
                flush=True,
            )

    @property
    def connection_count(self):

        return len(self.connections)

    async def broadcast(self, event):

        delivered = 0

        for queue in list(self.connections.values()):

            if queue.full():

                # Discard the oldest notification
                # for a slow client.
                queue.get_nowait()

            queue.put_nowait(event)

            delivered += 1

        return delivered