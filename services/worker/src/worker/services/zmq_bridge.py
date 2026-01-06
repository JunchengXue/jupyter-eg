"""ZMQ Bridge for kernel communication.

Bridges messages between Redis pub/sub and kernel ZMQ sockets.
"""

import asyncio
import json
import logging
from typing import Any

import zmq
import zmq.asyncio

from common.redis_client import RedisClient

logger = logging.getLogger(__name__)

# Redis channel prefixes
KERNEL_INPUT_CHANNEL_PREFIX = "jupyter_eg:kernel_input:"
KERNEL_MSG_CHANNEL_PREFIX = "jupyter_eg:kernel_msg:"


class ZMQBridge:
    """
    Bridges communication between Gateway (via Redis) and Kernel (via ZMQ).

    For each kernel:
    - Subscribes to Redis input channel for messages from Gateway
    - Forwards messages to kernel via ZMQ shell socket
    - Receives messages from kernel via ZMQ iopub socket
    - Publishes messages to Redis output channel for Gateway
    """

    def __init__(self, redis_client: RedisClient) -> None:
        self._redis = redis_client
        self._ctx = zmq.asyncio.Context()
        self._kernel_sockets: dict[str, dict[str, zmq.asyncio.Socket]] = {}
        self._bridge_tasks: dict[str, list[asyncio.Task]] = {}
        self._running = True

    async def start_bridge(
        self,
        kernel_id: str,
        connection_info: dict[str, Any],
    ) -> None:
        """Start ZMQ bridge for a kernel."""
        if kernel_id in self._kernel_sockets:
            logger.warning(f"Bridge already exists for kernel {kernel_id}")
            return

        logger.info(f"Starting ZMQ bridge for kernel {kernel_id}")

        # Create ZMQ sockets
        shell_socket = self._ctx.socket(zmq.DEALER)
        iopub_socket = self._ctx.socket(zmq.SUB)
        stdin_socket = self._ctx.socket(zmq.DEALER)
        control_socket = self._ctx.socket(zmq.DEALER)

        # Get connection details
        transport = connection_info.get("transport", "tcp")
        ip = connection_info.get("ip", "127.0.0.1")
        shell_port = connection_info["shell_port"]
        iopub_port = connection_info["iopub_port"]
        stdin_port = connection_info["stdin_port"]
        control_port = connection_info["control_port"]
        key = connection_info.get("key", "").encode()

        # Connect sockets
        shell_socket.connect(f"{transport}://{ip}:{shell_port}")
        iopub_socket.connect(f"{transport}://{ip}:{iopub_port}")
        stdin_socket.connect(f"{transport}://{ip}:{stdin_port}")
        control_socket.connect(f"{transport}://{ip}:{control_port}")

        # Subscribe to all iopub messages
        iopub_socket.setsockopt(zmq.SUBSCRIBE, b"")

        self._kernel_sockets[kernel_id] = {
            "shell": shell_socket,
            "iopub": iopub_socket,
            "stdin": stdin_socket,
            "control": control_socket,
        }

        # Start bridge tasks
        tasks = [
            asyncio.create_task(self._redis_to_zmq(kernel_id)),
            asyncio.create_task(self._zmq_iopub_to_redis(kernel_id)),
            asyncio.create_task(self._zmq_shell_to_redis(kernel_id)),
        ]
        self._bridge_tasks[kernel_id] = tasks

        logger.info(f"ZMQ bridge started for kernel {kernel_id}")

    async def stop_bridge(self, kernel_id: str) -> None:
        """Stop ZMQ bridge for a kernel."""
        if kernel_id not in self._kernel_sockets:
            return

        logger.info(f"Stopping ZMQ bridge for kernel {kernel_id}")

        # Cancel tasks
        if kernel_id in self._bridge_tasks:
            for task in self._bridge_tasks[kernel_id]:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
            del self._bridge_tasks[kernel_id]

        # Close sockets
        sockets = self._kernel_sockets.pop(kernel_id, {})
        for socket in sockets.values():
            socket.close()

        logger.info(f"ZMQ bridge stopped for kernel {kernel_id}")

    async def stop_all(self) -> None:
        """Stop all bridges."""
        self._running = False
        kernel_ids = list(self._kernel_sockets.keys())
        for kernel_id in kernel_ids:
            await self.stop_bridge(kernel_id)
        self._ctx.term()

    async def _redis_to_zmq(self, kernel_id: str) -> None:
        """Forward messages from Redis to ZMQ."""
        channel = f"{KERNEL_INPUT_CHANNEL_PREFIX}{kernel_id}"
        pubsub = self._redis.client.pubsub()

        try:
            await pubsub.subscribe(channel)
            logger.info(f"Subscribed to Redis channel: {channel}")

            async for message in pubsub.listen():
                logger.info(f"receive the msssage: {message}")
                if not self._running:
                    break

                if message["type"] != "message":
                    continue

                try:
                    data = json.loads(message["data"])
                    await self._send_to_kernel(kernel_id, data)
                except Exception as e:
                    logger.error(f"Error forwarding message to kernel: {e}")

        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error(f"Redis subscription error: {e}")
        finally:
            await pubsub.unsubscribe(channel)
            await pubsub.close()

    async def _zmq_iopub_to_redis(self, kernel_id: str) -> None:
        """Forward messages from ZMQ iopub to Redis."""
        sockets = self._kernel_sockets.get(kernel_id)
        if not sockets:
            return

        iopub_socket = sockets["iopub"]

        try:
            while self._running:
                try:
                    # Receive multipart ZMQ message
                    msg_parts = await asyncio.wait_for(
                        iopub_socket.recv_multipart(),
                        timeout=1.0,
                    )
                    message = self._deserialize_zmq_message(msg_parts, channel="iopub")
                    if message:
                        await self._publish_to_gateway(kernel_id, message)
                except asyncio.TimeoutError:
                    continue
                except Exception as e:
                    logger.error(f"Error receiving from iopub: {e}")

        except asyncio.CancelledError:
            raise

    async def _zmq_shell_to_redis(self, kernel_id: str) -> None:
        """Forward reply messages from ZMQ shell to Redis."""
        sockets = self._kernel_sockets.get(kernel_id)
        if not sockets:
            return

        shell_socket = sockets["shell"]

        try:
            while self._running:
                try:
                    # Receive multipart ZMQ message (replies from kernel)
                    msg_parts = await asyncio.wait_for(
                        shell_socket.recv_multipart(),
                        timeout=1.0,
                    )
                    message = self._deserialize_zmq_message(msg_parts, channel="shell")
                    if message:
                        await self._publish_to_gateway(kernel_id, message)
                except asyncio.TimeoutError:
                    continue
                except Exception as e:
                    logger.error(f"Error receiving from shell: {e}")

        except asyncio.CancelledError:
            raise

    async def _send_to_kernel(self, kernel_id: str, message: dict[str, Any]) -> None:
        """Send message to kernel via appropriate ZMQ socket."""
        logger.info(f"Sending message to kernel {kernel_id}: {message.get('header', {}).get('msg_type', 'unknown')}")
        sockets = self._kernel_sockets.get(kernel_id)
        if not sockets:
            logger.warning(f"No sockets for kernel {kernel_id}")
            return

        channel = message.get("channel", "shell")
        socket = sockets.get(channel)
        if not socket:
            socket = sockets["shell"]
            logger.info(f"Using shell socket for channel {channel}")

        # Serialize and send
        zmq_msg = self._serialize_zmq_message(message)
        logger.info(f"Serialized ZMQ message with {len(zmq_msg)} parts")
        await socket.send_multipart(zmq_msg)
        logger.info(f"Sent {message.get('header', {}).get('msg_type')} to kernel {kernel_id} via ZMQ")

    async def _publish_to_gateway(self, kernel_id: str, message: dict[str, Any]) -> None:
        """Publish message to Redis for gateway."""
        msg_type = message.get('header', {}).get('msg_type', 'unknown')
        logger.info(f"Publishing {msg_type} from kernel {kernel_id} to gateway")
        await self._redis.publish_kernel_message(kernel_id, message)
        logger.info(f"Published {msg_type} from kernel {kernel_id} to Redis")

    def _serialize_zmq_message(self, message: dict[str, Any]) -> list[bytes]:
        """Serialize a Jupyter message to ZMQ multipart format."""
        # Jupyter wire protocol: [ident, ..., DELIM, HMAC, header, parent, metadata, content, buffers...]
        DELIM = b"<IDS|MSG>"

        header = json.dumps(message.get("header", {})).encode()
        parent_header = json.dumps(message.get("parent_header", {})).encode()
        metadata = json.dumps(message.get("metadata", {})).encode()
        content = json.dumps(message.get("content", {})).encode()

        # For now, skip HMAC (empty signature)
        signature = b""

        # Build message parts
        parts = [
            DELIM,
            signature,
            header,
            parent_header,
            metadata,
            content,
        ]

        # Add buffers if present
        buffers = message.get("buffers", [])
        for buf in buffers:
            if isinstance(buf, bytes):
                parts.append(buf)
            else:
                parts.append(buf.encode() if isinstance(buf, str) else bytes(buf))

        return parts

    def _deserialize_zmq_message(self, msg_parts: list[bytes], channel: str = "iopub") -> dict[str, Any] | None:
        """Deserialize a ZMQ multipart message to Jupyter format."""
        DELIM = b"<IDS|MSG>"

        try:
            # Find delimiter
            delim_idx = msg_parts.index(DELIM)
            idents = msg_parts[:delim_idx]

            # Parts after delimiter: [signature, header, parent, metadata, content, buffers...]
            signature = msg_parts[delim_idx + 1]
            header = json.loads(msg_parts[delim_idx + 2])
            parent_header = json.loads(msg_parts[delim_idx + 3])
            metadata = json.loads(msg_parts[delim_idx + 4])
            content = json.loads(msg_parts[delim_idx + 5])
            buffers = msg_parts[delim_idx + 6:] if len(msg_parts) > delim_idx + 6 else []

            return {
                "header": header,
                "parent_header": parent_header,
                "metadata": metadata,
                "content": content,
                "buffers": buffers,
                "channel": channel,
            }

        except (ValueError, IndexError, json.JSONDecodeError) as e:
            logger.error(f"Failed to deserialize ZMQ message: {e}")
            return None


# Global instance
_zmq_bridge: ZMQBridge | None = None


async def get_zmq_bridge(redis_client: RedisClient) -> ZMQBridge:
    """Get or create ZMQ bridge instance."""
    global _zmq_bridge
    if _zmq_bridge is None:
        _zmq_bridge = ZMQBridge(redis_client)
    return _zmq_bridge


async def shutdown_zmq_bridge() -> None:
    """Shutdown ZMQ bridge."""
    global _zmq_bridge
    if _zmq_bridge is not None:
        await _zmq_bridge.stop_all()
        _zmq_bridge = None
