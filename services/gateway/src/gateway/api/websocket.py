"""WebSocket endpoint for Jupyter kernel channels."""

import asyncio
import base64
import json
import logging

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from gateway.services.kernel_service import KernelService, get_kernel_service

logger = logging.getLogger(__name__)

router = APIRouter(tags=["websocket"])


@router.get("/ws/test")
async def websocket_test() -> dict:
    """HTTP endpoint to test if websocket router is registered."""
    return {"status": "ok", "message": "WebSocket router is working"}


@router.websocket("/ws/echo")
async def websocket_echo(websocket: WebSocket) -> None:
    """Simple echo WebSocket for testing."""
    logger.info("Echo WebSocket connection request")
    await websocket.accept()
    logger.info("Echo WebSocket accepted")
    try:
        while True:
            data = await websocket.receive_text()
            logger.info(f"Echo received: {data}")
            await websocket.send_text(f"Echo: {data}")
    except WebSocketDisconnect:
        logger.info("Echo WebSocket disconnected")


@router.websocket("/api/kernels/{kernel_id}/channels")
async def kernel_channels(
    websocket: WebSocket,
    kernel_id: str,
) -> None:
    """
    WebSocket endpoint for Jupyter kernel communication.

    Proxies messages between WebSocket client and kernel through worker via Redis.
    """
    logger.info(f"WebSocket connection request for kernel {kernel_id}")

    # Handle subprotocol negotiation for Jupyter clients (VSCode, JupyterLab)
    # Common subprotocols: v1.kernel.websocket.jupyter.org
    requested_protocols = websocket.scope.get("subprotocols", [])
    logger.info(f"Requested subprotocols: {requested_protocols}")

    if requested_protocols:
        # Accept with the first requested subprotocol
        subprotocol = requested_protocols[0]
        await websocket.accept(subprotocol=subprotocol)
        logger.info(f"WebSocket accepted for kernel {kernel_id} with subprotocol: {subprotocol}")
    else:
        await websocket.accept()
        logger.info(f"WebSocket accepted for kernel {kernel_id} without subprotocol")

    # Get kernel service (don't use Depends for WebSocket)
    kernel_service = await get_kernel_service()

    # Verify kernel exists
    kernel = await kernel_service.get_kernel(kernel_id)
    if kernel is None:
        logger.warning(f"Kernel {kernel_id} not found, closing WebSocket")
        await websocket.close(code=4004, reason=f"Kernel {kernel_id} not found")
        return

    logger.info(f"Kernel {kernel_id} found, starting message bridge")
    await kernel_service.update_activity(kernel_id)

    try:
        ws_to_worker_task = asyncio.create_task(
            _ws_to_worker(websocket, kernel_id, kernel_service)
        )
        worker_to_ws_task = asyncio.create_task(
            _worker_to_ws(websocket, kernel_id, kernel_service)
        )

        done, pending = await asyncio.wait(
            [ws_to_worker_task, worker_to_ws_task],
            return_when=asyncio.FIRST_COMPLETED,
        )

        for task in pending:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    except WebSocketDisconnect:
        logger.info(f"WebSocket disconnected for kernel {kernel_id}")
    except Exception as e:
        logger.error(f"Error in kernel channels for {kernel_id}: {e}")
    finally:
        await kernel_service.update_activity(kernel_id)


async def _ws_to_worker(
    websocket: WebSocket,
    kernel_id: str,
    kernel_service: KernelService,
) -> None:
    """Forward messages from WebSocket to worker via Redis."""
    logger.info(f"Starting _ws_to_worker for kernel {kernel_id}")
    try:
        while True:
            logger.debug(f"Waiting for WebSocket message for kernel {kernel_id}")
            # Use receive() to handle both text and binary messages
            ws_message = await websocket.receive()

            if "text" in ws_message:
                data = ws_message["text"]
                logger.info(f"Gateway received text WebSocket data for kernel {kernel_id}: {data[:200]}...")
                message = json.loads(data)
            elif "bytes" in ws_message:
                # v1.kernel.websocket.jupyter.org uses binary format
                binary_data = ws_message["bytes"]
                logger.info(f"Gateway received binary WebSocket data for kernel {kernel_id}: {len(binary_data)} bytes")
                message = _parse_jupyter_v1_message(binary_data)
                if message is None:
                    logger.warning(f"Failed to parse binary message for kernel {kernel_id}")
                    continue
            else:
                logger.warning(f"Unknown message type for kernel {kernel_id}: {ws_message}")
                continue

            await kernel_service.update_activity(kernel_id)
            await kernel_service.send_kernel_message(kernel_id, message)
            logger.info(f"Message sent to Redis for kernel {kernel_id}")
    except WebSocketDisconnect:
        logger.info(f"WebSocket disconnected in _ws_to_worker for kernel {kernel_id}")
        raise
    except Exception as e:
        logger.error(f"Error forwarding WS to worker for kernel {kernel_id}: {e}")
        raise


def _deserialize_ws_v1(ws_msg: bytes) -> tuple[str, list[bytes]]:
    """
    Deserialize a message using the v1 protocol.

    Based on jupyter_server.services.kernels.connection.base.deserialize_msg_from_ws_v1

    Format:
    - First 8 bytes: uint64 little-endian, number of offsets
    - Next n * 8 bytes: uint64 little-endian offsets (absolute positions)
    - Data at those offsets: channel, header, parent_header, metadata, content, [buffers...]

    Returns:
        tuple of (channel, msg_list) where msg_list contains raw bytes for each part
    """
    offset_number = int.from_bytes(ws_msg[:8], "little")
    offsets = [
        int.from_bytes(ws_msg[8 * (i + 1) : 8 * (i + 2)], "little")
        for i in range(offset_number)
    ]
    channel = ws_msg[offsets[0] : offsets[1]].decode("utf-8")
    msg_list = [ws_msg[offsets[i] : offsets[i + 1]] for i in range(1, offset_number - 1)]
    # Last part goes to end of message
    msg_list.append(ws_msg[offsets[-1] :])
    return channel, msg_list


def _parse_jupyter_v1_message(data: bytes) -> dict | None:
    """
    Parse Jupyter v1 WebSocket binary message format into a dict.

    The v1 protocol format (from jupyter_server):
    - First 8 bytes: uint64 little-endian, number of offsets (n)
    - Next n * 8 bytes: uint64 little-endian offsets for each part
    - Remaining bytes: message parts concatenated

    Parts order: channel, header, parent_header, metadata, content, [buffers...]
    """
    try:
        # Try plain JSON first if data looks like JSON
        if len(data) > 0 and data[0] == ord("{"):
            try:
                return json.loads(data.decode("utf-8"))
            except json.JSONDecodeError:
                pass

        # Use v1 protocol deserializer
        channel, msg_list = _deserialize_ws_v1(data)

        # msg_list contains: header, parent_header, metadata, content, [buffers...]
        header = json.loads(msg_list[0].decode("utf-8"))
        parent_header = json.loads(msg_list[1].decode("utf-8")) if msg_list[1] else {}
        metadata = json.loads(msg_list[2].decode("utf-8")) if msg_list[2] else {}
        content = json.loads(msg_list[3].decode("utf-8")) if msg_list[3] else {}

        # Construct standard Jupyter message format
        message = {
            "channel": channel,
            "header": header,
            "parent_header": parent_header,
            "metadata": metadata,
            "content": content,
            "buffers": [],
        }

        # Handle additional buffers (convert to base64 for JSON serialization)
        for i in range(4, len(msg_list)):
            buf = msg_list[i]
            if buf:  # Skip empty buffers
                message["buffers"].append(base64.b64encode(buf).decode("ascii"))

        logger.debug(f"Parsed v1 message: channel={channel}, msg_type={header.get('msg_type', 'unknown')}")
        return message

    except Exception as e:
        logger.error(f"Error parsing v1 message: {e}")
        return None


async def _worker_to_ws(
    websocket: WebSocket,
    kernel_id: str,
    kernel_service: KernelService,
    use_binary: bool = True,
) -> None:
    """Forward messages from worker to WebSocket via Redis pub/sub."""
    logger.info(f"Starting _worker_to_ws for kernel {kernel_id}, use_binary={use_binary}")
    try:
        async for message in kernel_service.receive_kernel_messages(kernel_id):
            msg_type = message.get("header", {}).get("msg_type", "unknown")
            logger.info(f"Gateway received message from worker for kernel {kernel_id}: {msg_type}")

            # Check if client uses v1 binary protocol
            subprotocols = websocket.scope.get("subprotocols", [])
            if use_binary and "v1.kernel.websocket.jupyter.org" in subprotocols:
                binary_data = _encode_jupyter_v1_message(message)
                await websocket.send_bytes(binary_data)
                logger.info(f"Binary message sent to WebSocket for kernel {kernel_id}")
            else:
                await websocket.send_text(json.dumps(message))
                logger.info(f"Text message sent to WebSocket for kernel {kernel_id}")
    except WebSocketDisconnect:
        logger.info(f"WebSocket disconnected in _worker_to_ws for kernel {kernel_id}")
        raise
    except Exception as e:
        logger.error(f"Error forwarding worker to WS for kernel {kernel_id}: {e}")
        raise


def _serialize_ws_v1(msg_list: list[bytes], channel: str) -> bytes:
    """
    Serialize a message using the v1 protocol.

    Based on jupyter_server.services.kernels.connection.base.serialize_msg_to_ws_v1

    Args:
        msg_list: List of message parts [header, parent_header, metadata, content, buffers...]
        channel: Channel name (shell, iopub, etc.)

    Returns:
        Binary message in v1 format
    """
    channel_bytes = channel.encode("utf-8")

    # Calculate absolute offsets
    # Header size: 8 bytes for count + 8 bytes per offset (including one extra for end marker)
    header_size = 8 * (1 + len(msg_list) + 1 + 1)  # count + offsets + channel offset + end

    offsets: list[int] = [header_size]  # First offset is where channel starts
    offsets.append(len(channel_bytes) + offsets[-1])  # After channel
    for msg in msg_list:
        offsets.append(len(msg) + offsets[-1])

    # Build binary message
    offset_number = len(offsets).to_bytes(8, byteorder="little")
    offset_bytes = [offset.to_bytes(8, byteorder="little") for offset in offsets]
    return b"".join([offset_number, *offset_bytes, channel_bytes, *msg_list])


def _encode_jupyter_v1_message(message: dict) -> bytes:
    """
    Encode a Jupyter message to v1 WebSocket binary format.

    The v1 protocol format (matching jupyter_server):
    - First 8 bytes: uint64 little-endian, number of offsets
    - Next n * 8 bytes: uint64 little-endian offsets (absolute positions)
    - Data at those offsets: channel, header, parent_header, metadata, content, [buffers...]
    """
    try:
        # Prepare message parts as bytes
        msg_list = [
            json.dumps(message.get("header", {})).encode("utf-8"),
            json.dumps(message.get("parent_header", {})).encode("utf-8"),
            json.dumps(message.get("metadata", {})).encode("utf-8"),
            json.dumps(message.get("content", {})).encode("utf-8"),
        ]

        # Add any buffers (decode from base64 if needed)
        for buf in message.get("buffers", []):
            if isinstance(buf, bytes):
                msg_list.append(buf)
            elif isinstance(buf, str):
                # Assume base64 encoded
                try:
                    msg_list.append(base64.b64decode(buf))
                except Exception:
                    msg_list.append(buf.encode("utf-8"))

        channel = message.get("channel", "shell")
        return _serialize_ws_v1(msg_list, channel)

    except Exception as e:
        logger.error(f"Error encoding v1 message: {e}")
        # Fallback to simple JSON
        return json.dumps(message).encode("utf-8")
