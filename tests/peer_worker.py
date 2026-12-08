"""Peer chay trong process rieng de kiem tra ket noi lien tien trinh."""
import asyncio
import sys
from apps.peer import PeerNode, TrackerClient


async def run():
    """Connect a test peer to the tracker and exchange a probe frame."""
    address = sys.argv[3] if len(sys.argv) > 3 else None
    tracker = TrackerClient(sys.argv[1])
    username = "alice" if sys.argv[2] == "sender" else "bob"
    await tracker.login(username, "123")
    node = PeerNode(sys.argv[2], username, tracker,
                    "0.0.0.0", 0, advertised_ip=address)
    await node.start()
    print("READY", flush=True)
    try:
        if sys.argv[2] == "sender":
            await node.connect_peer("receiver")
            await node.send("receiver", {"type": "probe"})
            _, reply = await asyncio.wait_for(node.incoming.get(), 5)
            assert reply["type"] == "ack"
        else:
            remote, frame = await asyncio.wait_for(node.incoming.get(), 30)
            assert frame["type"] == "probe"
            await node.send(remote, {"type": "ack"})
            await asyncio.sleep(0.1)
        print("PASS", flush=True)
    finally:
        await node.close()
        await tracker.logout()


loop = asyncio.new_event_loop()
asyncio.set_event_loop(loop)
try:
    loop.run_until_complete(run())
finally:
    loop.close()
