import asyncio, json, os
from aiohttp import web, WSMsgType

PORT = int(os.environ.get("PORT", 8765))
DATA_DIR = os.environ.get("DATA_DIR", "data")
os.makedirs(DATA_DIR, exist_ok=True)
rooms = {}


def path_of(name):
    safe = "".join(c for c in name if c.isalnum() or c in "-_") or "default"
    return os.path.join(DATA_DIR, safe + ".json")


def get_room(name):
    if name not in rooms:
        objects = {}
        p = path_of(name)
        if os.path.exists(p):
            with open(p) as f:
                objects = json.load(f)
        props = {}
        if os.path.exists(path_of(name) + ".props"):
            with open(path_of(name) + ".props") as f:
                props = json.load(f)
        rooms[name] = {"clients": {}, "objects": objects, "props": props, "dirty": False}
    return rooms[name]


def save_room(name):
    room = rooms[name]
    with open(path_of(name), "w") as f:
        json.dump(room["objects"], f)
    with open(path_of(name) + ".props", "w") as f:
        json.dump(room["props"], f)
    room["dirty"] = False


async def broadcast(room, msg, exclude=None):
    data = json.dumps(msg)
    for ws in list(room["clients"]):
        if ws is not exclude:
            try:
                await ws.send_str(data)
            except Exception:
                pass


def presence(room):
    return {"type": "presence", "users": [c["name"] for c in room["clients"].values()]}


async def ws_handler(request):
    ws = web.WebSocketResponse(max_msg_size=256 * 1024 * 1024, heartbeat=20)
    await ws.prepare(request)
    room_name = None
    try:
        async for msg in ws:
            if msg.type != WSMsgType.TEXT:
                continue
            m = json.loads(msg.data)
            t = m.get("type")
            if t == "join":
                room_name = m.get("room", "default")
                room = get_room(room_name)
                room["clients"][ws] = {"name": m.get("user", "?"), "color": m.get("color", [1, 0.5, 0])}
                await ws.send_str(json.dumps({"type": "snapshot", "objects": room["objects"], "props": room["props"]}))
                await broadcast(room, presence(room))
                continue
            if room_name is None:
                continue
            room = rooms[room_name]
            info = room["clients"][ws]
            if t == "cursor":
                await broadcast(room, {"type": "cursor", "user": info["name"],
                                       "color": info["color"], "pos": m["pos"]}, exclude=ws)
            elif t == "view":
                await broadcast(room, {"type": "view", "user": info["name"], "color": info["color"],
                                       "pos": m["pos"], "dir": m["dir"],
                                       "mode": m.get("mode", "OBJECT"), "obj": m.get("obj", "")}, exclude=ws)
            elif t == "add":
                room["objects"][m["id"]] = {
                    "name": m["name"], "matrix": m["matrix"], "glb": m.get("glb"),
                    "kind": m.get("kind", "EMPTY"), "data": m.get("data", {}),
                    "parts": m.get("parts", []), "meshes": {}}
                room["dirty"] = True
                await broadcast(room, m, exclude=ws)
            elif t == "mesh":
                obj = room["objects"].get(m["id"])
                if obj is not None:
                    obj.setdefault("meshes", {})[m["part"]] = {"verts": m["verts"], "faces": m["faces"]}
                    room["dirty"] = True
                await broadcast(room, m, exclude=ws)
            elif t == "props":
                room["props"].update(m["values"])
                room["dirty"] = True
                await broadcast(room, m, exclude=ws)
            elif t == "transform":
                obj = room["objects"].get(m["id"])
                if obj:
                    obj["matrix"] = m["matrix"]
                    room["dirty"] = True
                await broadcast(room, m, exclude=ws)
            elif t == "remove":
                room["objects"].pop(m["id"], None)
                room["dirty"] = True
                await broadcast(room, m, exclude=ws)
    finally:
        if room_name and room_name in rooms:
            room = rooms[room_name]
            room["clients"].pop(ws, None)
            await broadcast(room, presence(room))
    return ws


async def saver(app):
    while True:
        await asyncio.sleep(5)
        for name, room in list(rooms.items()):
            if room["dirty"]:
                save_room(name)


async def on_startup(app):
    app["saver"] = asyncio.create_task(saver(app))


app = web.Application()
app.router.add_get("/", lambda r: web.Response(text="collab ok"))
app.router.add_get("/ws", ws_handler)
app.on_startup.append(on_startup)

if __name__ == "__main__":
    web.run_app(app, port=PORT)
