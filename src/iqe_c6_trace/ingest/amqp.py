import asyncio
import json
import logging
from typing import Any

import aio_pika
import asyncpg

from ..config import Settings
from .normalize import normalize_bus_message
from .store import insert_events, quarantine

log = logging.getLogger(__name__)


class BusConsumer:
    def __init__(self, settings: Settings, pool: asyncpg.Pool) -> None:
        self.settings = settings
        self.pool = pool
        self.connection: aio_pika.abc.AbstractRobustConnection | None = None
        self.task: asyncio.Task[None] | None = None
        self.stopping = asyncio.Event()

    async def start(self) -> None:
        if self.settings.amqp_enabled and self.settings.amqp_url:
            self.task = asyncio.create_task(self._run(), name="c6-amqp-consumer")

    async def stop(self) -> None:
        self.stopping.set()
        if self.task:
            self.task.cancel()
            try:
                await self.task
            except asyncio.CancelledError:
                pass
        if self.connection and not self.connection.is_closed:
            await self.connection.close()

    async def _run(self) -> None:
        delay = 1
        while not self.stopping.is_set():
            try:
                await self._consume()
                delay = 1
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("C6 RabbitMQ consumer disconnected, retrying in %ss", delay)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 30)

    async def _consume(self) -> None:
        self.connection = await aio_pika.connect_robust(
            self.settings.amqp_url, client_properties={"connection_name": "c6-trace-sidecar"}
        )
        channel = await self.connection.channel()
        await channel.set_qos(prefetch_count=self.settings.amqp_prefetch)
        bindings = (
            (self.settings.amqp_cmd_queue, "ci.cmd.#"),
            (self.settings.amqp_result_queue, "ci.result.#"),
            (self.settings.amqp_event_queue, "ci.event.#"),
        )
        for queue_name, routing in bindings:
            queue = await channel.declare_queue(queue_name, durable=True, passive=True)
            await queue.consume(self._handler(queue_name), no_ack=False)
            log.info("C6 consuming pre-bound queue %s for %s", queue_name, routing)
        await self.stopping.wait()

    def _handler(self, queue_name: str):
        async def handle(message: aio_pika.abc.AbstractIncomingMessage) -> None:
            try:
                payload: Any = json.loads(message.body)
                if not isinstance(payload, dict):
                    raise ValueError("AMQP payload must be a JSON object")
                payload.setdefault("msg_id", message.message_id)
                if not payload.get("run_id") and message.correlation_id:
                    payload.setdefault("correlation_id", message.correlation_id)
                event = normalize_bus_message(message.routing_key, payload)
                await insert_events(self.pool, [event])
            except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as exc:
                try:
                    parsed = json.loads(message.body)
                except Exception:
                    parsed = {"raw": message.body[:8192].decode("utf-8", errors="replace")}
                await quarantine(
                    self.pool, queue_name, message.routing_key, str(exc), parsed
                )
            except Exception:
                log.exception("C6 failed to store bus message from %s", queue_name)
                await message.nack(requeue=True)
                await asyncio.sleep(0.5)
                return
            await message.ack()

        return handle
