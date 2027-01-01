import asyncio
import contextlib

from polymarket._internal.ws.heartbeat import SendText

_PING = "ping"
_PONG = "pong"


class SportsWebSocketHeartbeat:
    """Text ping responder for the Sports stream.

    The Sports WebSocket server uses WebSocket protocol PING/PONG frames for
    keepalive, which ``websockets`` handles directly via its built-in
    ``ping_interval`` and ``ping_timeout``. If a raw text ``"ping"`` frame
    (lowercase) arrives, the client still replies with raw text ``"pong"``.
    Absence of text pings does not mark the connection stale.
    """

    def __init__(self) -> None:
        self._send: SendText | None = None
        self._pending_pongs: set[asyncio.Task[bool]] = set()

    async def start(self, send: SendText) -> None:
        self._send = send

    async def stop(self) -> None:
        self._send = None
        # Cancel before awaiting: a stuck send (e.g. a half-dead socket) must
        # not block shutdown. With cancellation, gather returns promptly.
        pending = list(self._pending_pongs)
        self._pending_pongs.clear()
        for task in pending:
            if not task.done():
                task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    def handle(self, message: str) -> bool:
        if message != _PING:
            return False
        send = self._send
        if send is not None:
            task = asyncio.create_task(_send_pong(send))
            self._pending_pongs.add(task)
            task.add_done_callback(self._pending_pongs.discard)
        return True

    def is_stale(self, now: float) -> bool:
        return False


async def _send_pong(send: SendText) -> bool:
    with contextlib.suppress(Exception):
        return await send(_PONG)
    return False
