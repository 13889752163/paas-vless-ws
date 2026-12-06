import asyncio
import os
import socket
import struct
import uuid as uuidlib

import websockets

NODE_UUID = uuidlib.UUID(os.environ["VLESS_UUID"]).bytes
WS_PATH = os.environ.get("VLESS_PATH", "/ray")


class Stream:
    """Turn WS binary messages into a byte stream."""

    def __init__(self, ws):
        self.ws = ws
        self.buf = bytearray()

    async def read_exact(self, n):
        while len(self.buf) < n:
            msg = await self.ws.recv()
            if isinstance(msg, str):
                msg = msg.encode()
            self.buf.extend(msg)
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    async def read_some(self, n=65536):
        if self.buf:
            out = bytes(self.buf[:n])
            del self.buf[:n]
            return out
        msg = await self.ws.recv()
        if isinstance(msg, str):
            msg = msg.encode()
        return msg


async def handle(ws):
    seen_path = ws.request.path.split("?")[0]
    print("ws connection path: " + seen_path, flush=True)
    if seen_path != WS_PATH and seen_path != "/":
        await ws.close(code=1008)
        return
    stream = Stream(ws)
    try:
        ver = await stream.read_exact(1)
        uid = await stream.read_exact(16)
        if uid != NODE_UUID:
            await ws.close(code=1008)
            return
        optlen = (await stream.read_exact(1))[0]
        if optlen:
            await stream.read_exact(optlen)
        cmd = (await stream.read_exact(1))[0]
        if cmd != 1:  # TCP only
            await ws.close(code=1008)
            return
        port = struct.unpack(">H", await stream.read_exact(2))[0]
        atype = (await stream.read_exact(1))[0]
        if atype == 1:
            host = socket.inet_ntoa(await stream.read_exact(4))
        elif atype == 2:
            dlen = (await stream.read_exact(1))[0]
            host = (await stream.read_exact(dlen)).decode()
        elif atype == 3:
            host = socket.inet_ntop(socket.AF_INET6, await stream.read_exact(16))
        else:
            await ws.close(code=1008)
            return
        reader, writer = await asyncio.open_connection(host, port)
        # VLESS response header
        await ws.send(bytes([ver[0], 0]))
        # flush any payload already buffered
        if stream.buf:
            writer.write(bytes(stream.buf))
            stream.buf.clear()
            await writer.drain()

        async def c2s():
            try:
                while True:
                    data = await stream.read_some()
                    if not data:
                        break
                    writer.write(data)
                    await writer.drain()
            except Exception:
                pass
            finally:
                try:
                    writer.close()
                except Exception:
                    pass

        async def s2c():
            try:
                while True:
                    data = await reader.read(65536)
                    if not data:
                        break
                    await ws.send(data)
            except Exception:
                pass
            finally:
                try:
                    await ws.close()
                except Exception:
                    pass

        await asyncio.gather(c2s(), s2c())
    except Exception:
        try:
            await ws.close()
        except Exception:
            pass


async def main():
    port = int(os.environ.get("PORT", "8080"))
    async with websockets.serve(handle, "0.0.0.0", port, max_size=None):
        print("vless-ws listening on port " + str(port), flush=True)
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
