"""One relay connection shared by the live sender and the on-demand history worker.

The relay carries receipts and control frames (including history requests) on the same data socket, so a single
reader task routes every incoming message: control commands to the history worker, history receipts to it as well,
live receipts to the market/account sender. Writes are whole messages and may interleave; acknowledgements are
matched by the sender that wrote the frame.
"""
import asyncio
import json

from websockets.exceptions import ConnectionClosed

from leafquant_runtime.iam_ingress import WireProtocolUnsupportedError

from . import view_v2

MAX_QUEUED_COMMANDS = 8


class ViewSocket:
    def __init__(self, socket):
        self.socket = socket
        self.receipts = asyncio.Queue()
        self.history_receipts = asyncio.Queue()
        self.commands = asyncio.Queue()
        self._reader = None
        self._queued = set()

    def start(self):
        self._reader = asyncio.create_task(self._read())
        return self

    async def close(self):
        if self._reader is not None:
            self._reader.cancel()
            await asyncio.gather(self._reader, return_exceptions=True)

    async def send(self, wire):
        await self.socket.send(wire)

    def _route(self, raw):
        try:
            value = json.loads(raw)
        except (TypeError, ValueError):
            return self.receipts.put_nowait(raw)
        if isinstance(value, dict) and value.get("view_protocol") == view_v2.CONTROL_PROTOCOL:
            for command in value.get("commands") or ():
                view_v2.validate_request(command)
                key = command["request_id"]
                if key in self._queued:
                    continue
                if len(self._queued) >= MAX_QUEUED_COMMANDS:
                    raise ValueError("MT5 history command queue exceeded")
                self._queued.add(key)
                self.commands.put_nowait(command)
            return None
        if isinstance(value, dict) and str(value.get("source_session", "")).startswith(view_v2.HISTORY_SESSION):
            return self.history_receipts.put_nowait(raw)
        return self.receipts.put_nowait(raw)

    async def _read(self):
        try:
            while True:
                self._route(await self.socket.recv())
        except ConnectionClosed as error:
            rcvd = getattr(error, "rcvd", None)
            if getattr(rcvd, "code", None) == 4001:
                reason = getattr(rcvd, "reason", None) or "Collector wire_protocol unsupported"
                error = WireProtocolUnsupportedError(reason)
            for queue in (self.receipts, self.history_receipts, self.commands):
                queue.put_nowait(error)
        except BaseException as error:  # connection loss or protocol violation: wake every waiter with it
            for queue in (self.receipts, self.history_receipts, self.commands):
                queue.put_nowait(error)
            if isinstance(error, asyncio.CancelledError):
                raise

    @staticmethod
    def _item(item):
        if isinstance(item, BaseException):
            raise item
        return item

    async def recv(self):
        """Next live receipt (the sender's transport.recv())."""
        return self._item(await self.receipts.get())

    async def history_receipt(self):
        return self._item(await self.history_receipts.get())

    def command_ready(self):
        return not self.commands.empty()

    async def next_command(self):
        return self._item(await self.commands.get())

    def done(self, request_id):
        self._queued.discard(request_id)
