"""Loopback node RPC for the devnet's lookup services.

Block reads go to the devnet's private relay. Transactions by ID and the waiting
transactions come from the devnet's public wallet server, because the relay offers
neither. Every caller checks a transaction against the ID it asked for."""
import asyncio
import json
import os
import ssl
import sys
from pathlib import Path

from aiohttp import ClientError, ClientSession, ClientTimeout, TCPConnector, web

sys.path.append(str(Path(__file__).resolve().parent / "lib"))
import grpc  # noqa: E402

CREDENTIALS = Path(os.environ["CREDENTIALS_DIRECTORY"])
RELAY = json.loads((CREDENTIALS / "network").read_text())["rpc_url"]
HEADERS = {
    "Authorization": "Bearer " + (CREDENTIALS / "access").read_text().strip(),
    "Content-Type": "application/json",
}
TLS = ssl.create_default_context(cafile=str(CREDENTIALS / "ca"))
WALLET_SERVER = "nu9-devnet.valargroup.dev:443"
READ_AHEAD = int(os.environ.get("READ_AHEAD", "0"))
SERVICE = "/cash.z.wallet.sdk.rpc.CompactTxStreamer/"
# Every pool, PQ transparent included, so no waiting transaction is left out.
ALL_POOLS = b"\x1a\x05\x01\x02\x03\x04\x05"


def fields(data):
    """The length-delimited fields of a protobuf message, as (number, bytes)."""
    at, found = 0, []

    def varint():
        """The number at `at`, which moves past it."""
        nonlocal at
        value = shift = 0
        while True:
            byte = data[at]
            at += 1
            value |= (byte & 127) << shift
            shift += 7
            if byte < 128:
                return value

    while at < len(data):
        key = varint()
        if key & 7 == 2:
            size = varint()
            found.append((key >> 3, data[at:at + size]))
            at += size
        elif key & 7 == 0:
            varint()
        else:
            raise ValueError("unexpected protobuf field")
    return found


async def transaction(app, txid):
    """The serialized transaction `txid`, or a not-found error as a node reports it."""
    request = b"\x1a\x20" + bytes.fromhex(txid)[::-1]
    for wait in (0.25, 0.5, 1, 2, None):
        try:
            async with app["transactions"]:
                reply = await app["transaction"](request, timeout=12)
            break
        except grpc.aio.AioRpcError as error:
            if error.code() == grpc.StatusCode.NOT_FOUND:
                return {"error": {"code": -5, "message": "No such transaction"}}
            if error.code() != grpc.StatusCode.UNAVAILABLE or wait is None:
                raise
        await asyncio.sleep(wait)
    return {"result": next(value for number, value in fields(reply) if number == 1).hex()}


async def mempool(app):
    """The IDs of every waiting transaction, in display order."""
    for wait in (0.25, 0.5, 1, None):
        ids = []
        try:
            async for reply in app["mempool"](ALL_POOLS, timeout=12):
                ids += [value[::-1].hex() for number, value in fields(reply) if number == 2]
            return {"result": ids}
        except grpc.aio.AioRpcError as error:
            if error.code() != grpc.StatusCode.UNAVAILABLE or wait is None:
                raise
        await asyncio.sleep(wait)


async def relay(app, call):
    """The relay's own answer to `call`."""
    async with app["http"].post(
            RELAY, data=json.dumps(call), headers=HEADERS, ssl=TLS,
            allow_redirects=False) as response:
        if response.status != 200:
            raise web.HTTPServiceUnavailable()
        return await response.json(content_type=None)


async def next_block(app, call):
    """Raw block by height, with the following READ_AHEAD heights already on their way.

    Only for a first read of settled history: a block fetched early isn't checked again."""
    height, waiting = int(call["params"][0]), app["ahead"]
    for old in [at for at in waiting if not height <= at <= height + READ_AHEAD]:
        waiting.pop(old).cancel()
    for at in range(height, height + READ_AHEAD + 1):
        if at not in waiting:
            waiting[at] = asyncio.create_task(relay(app, {**call, "params": [str(at), 0]}))
    return dict(await waiting.pop(height))


async def answer(app, call):
    """The reply to one RPC call, from whichever server offers that method."""
    method, args = call["method"], call.get("params", [])
    if method == "getrawtransaction":
        reply = await transaction(app, args[0])
    elif method == "getrawmempool":
        reply = await mempool(app)
    elif READ_AHEAD and method == "getblock" and args[1:] == [0] and len(args[0]) < 10:
        reply = await next_block(app, call)
    else:
        reply = await relay(app, call)
    reply.setdefault("error", None)
    return {**reply, "jsonrpc": "2.0", "id": call.get("id")}


async def forward(request):
    """Answers one call or a batch, or 503 when the devnet's servers can't."""
    call = await request.json()
    try:
        if isinstance(call, list):
            return web.json_response(
                await asyncio.gather(*(answer(request.app, one) for one in call)))
        return web.json_response(await answer(request.app, call))
    except (ClientError, TimeoutError, grpc.aio.AioRpcError, web.HTTPServiceUnavailable) as error:
        methods = {one["method"] for one in (call if isinstance(call, list) else [call])}
        reason = f"{error.code().name} {error.details()[:120]}" if isinstance(error, grpc.aio.AioRpcError) else type(error).__name__
        print("refused", ",".join(sorted(methods)), reason, file=sys.stderr, flush=True)
        raise web.HTTPServiceUnavailable() from None


async def session(app):
    """Keeps the connections to the relay and the wallet server open while this runs."""
    async with (
        ClientSession(timeout=ClientTimeout(total=60, sock_read=15), trust_env=False,
                      connector=TCPConnector(limit=8)) as app["http"],
        grpc.aio.secure_channel(
            WALLET_SERVER, grpc.ssl_channel_credentials(),
            options=[("grpc.max_receive_message_length", 8 << 20)]) as channel,
    ):
        # Wallets share this server, and it turns bursts away.
        app["transactions"] = asyncio.Semaphore(4)
        app["transaction"] = channel.unary_unary(SERVICE + "GetTransaction")
        app["ahead"] = {}
        app["mempool"] = channel.unary_stream(SERVICE + "GetMempoolTx")
        yield


app = web.Application()
app.cleanup_ctx.append(session)
app.router.add_post("/", forward)
web.run_app(app, host="127.0.0.1", port=int(os.environ.get("NODE_PORT", "19450")),
            access_log=None, print=None)
