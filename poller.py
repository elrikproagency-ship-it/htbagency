#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Octavia - Poller CAPI "le fan a VRAIMENT ecrit"
================================================
Toutes les X minutes :
  1) via le MCP OnlyChat (https://mcp.only-chat.ai/mcp), recupere les fans recents
     des bots France et lit leur 1er message
  2) decode le fbclid cache en caracteres invisibles dans ce 1er message
  3) envoie un evenement Meta Conversions API (CAPI) avec ce fbclid
     -> Meta compte la conversion SEULEMENT quand le fan a ecrit, et l'attribue a la bonne pub

SECRETS = variables d'environnement (JAMAIS en dur) :
  META_PIXEL_ID       -> 997446333188671
  META_CAPI_TOKEN     -> (nouveau token Meta regenere)
  ONLYCHAT_API_KEY    -> (nouvelle cle oc_live_ regeneree)
  ONLYCHAT_MCP_URL    -> https://mcp.only-chat.ai/mcp
  FRANCE_CREATOR_IDS  -> "cms1saj4s1pz42uooxerpdcml,cmv433f0n61gh01n2q7rgh9lk"  (France test + Francophone)
  EVENT_NAME          -> "Lead"   (l'evenement sur lequel Meta optimisera)
  POLL_SECONDS        -> 300
  LOOKBACK_MIN        -> 60   (ne traite que les convs dont le 1er msg date de moins de X min)
"""
import os, re, json, time, asyncio, hashlib, pathlib, requests
from datetime import datetime, timezone
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client, create_mcp_http_client

PIXEL_ID     = os.environ["META_PIXEL_ID"]
CAPI_TOKEN   = os.environ["META_CAPI_TOKEN"]
OC_KEY       = os.environ["ONLYCHAT_API_KEY"]
OC_MCP_URL   = os.environ.get("ONLYCHAT_MCP_URL", "https://mcp.only-chat.ai/mcp")
CREATOR_IDS  = [c.strip() for c in os.environ.get("FRANCE_CREATOR_IDS", "").split(",") if c.strip()]
EVENT_NAME   = os.environ.get("EVENT_NAME", "Lead")
POLL_SECONDS = int(os.environ.get("POLL_SECONDS", "300"))
LOOKBACK_MIN = int(os.environ.get("LOOKBACK_MIN", "60"))
STATE_FILE   = pathlib.Path(os.environ.get("STATE_FILE", "sent_events.json"))

GRAPH = f"https://graph.facebook.com/v21.0/{PIXEL_ID}/events"

# ---------- decodage du fbclid cache (doit matcher la page-pont) ----------
ZW0, ZW1, SENT = "\u200b", "\u200c", "\u2060"
def decode_fbclid(text):
    if not text or SENT not in text:
        return None
    try:
        payload = text.split(SENT)[1]
        bits = "".join("0" if c == ZW0 else "1" for c in payload if c in (ZW0, ZW1))
        chars = [chr(int(bits[i:i+8], 2)) for i in range(0, len(bits) - 7, 8)]
        return ("".join(chars).strip()) or None
    except Exception:
        return None

# ---------- envoi CAPI a Meta ----------
def send_capi(fbclid, event_ts, fan_id):
    fbc = f"fb.1.{event_ts * 1000}.{fbclid}"
    ext_id = hashlib.sha256(str(fan_id).encode()).hexdigest()
    payload = {
        "data": [{
            "event_name": EVENT_NAME,
            "event_time": int(event_ts),
            "action_source": "business_messaging",
            "event_id": f"msg_{fan_id}",
            "user_data": {"fbc": fbc, "external_id": ext_id},
        }],
        "access_token": CAPI_TOKEN,
    }
    r = requests.post(GRAPH, json=payload, timeout=20)
    r.raise_for_status()
    return r.json()

# ---------- helpers MCP ----------
def _parse(result):
    """Extrait le JSON renvoye par un outil MCP (contenu texte)."""
    for item in getattr(result, "content", []) or []:
        txt = getattr(item, "text", None)
        if txt:
            try: return json.loads(txt)
            except Exception: return txt
    return None

def _to_epoch(ts):
    if ts is None: return None
    if isinstance(ts, (int, float)): return int(ts if ts < 1e12 else ts/1000)
    try: return int(datetime.fromisoformat(str(ts).replace("Z", "+00:00")).timestamp())
    except Exception: return None

async def fetch_new_first_messages():
    """Renvoie [{fan_id, text, ts}] : 1er message des conversations recentes des bots France."""
    out = []
    cutoff = time.time() - LOOKBACK_MIN * 60
    client = create_mcp_http_client(headers={"Authorization": f"Bearer {OC_KEY}"})
    async with streamable_http_client(OC_MCP_URL, http_client=client) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            for cid in CREATOR_IDS:
                fans = _parse(await session.call_tool("list_fans", {
                    "platform": "telegram", "creatorId": cid, "pageIndex": 0, "pageSize": 50}))
                fan_list = (fans or {}).get("data") or fans.get("fans") if isinstance(fans, dict) else fans
                for fan in (fan_list or []):
                    fid = fan.get("id") or fan.get("fanId") or fan.get("platformId")
                    if not fid:
                        continue
                    msgs = _parse(await session.call_tool("get_fan_messages", {
                        "platform": "telegram", "creatorId": cid, "fanId": fid}))
                    arr = (msgs or {}).get("data") or (msgs or {}).get("messages") if isinstance(msgs, dict) else msgs
                    if not arr:
                        continue
                    # 1er message du fan (le plus ancien) = celui qui porte le fbclid
                    first = sorted(arr, key=lambda m: _to_epoch(m.get("createdAt") or m.get("date") or m.get("ts")) or 0)[0]
                    ts = _to_epoch(first.get("createdAt") or first.get("date") or first.get("ts")) or int(time.time())
                    if ts < cutoff:            # conversation trop ancienne -> on ignore
                        continue
                    text = first.get("text") or first.get("content") or first.get("body") or ""
                    out.append({"fan_id": str(fid), "text": text, "ts": ts})
    return out

# ---------- etat (dedup) ----------
def load_state():
    try: return set(json.loads(STATE_FILE.read_text()))
    except Exception: return set()
def save_state(s):
    STATE_FILE.write_text(json.dumps(sorted(s)))

def run_once():
    sent = load_state()
    convs = asyncio.run(fetch_new_first_messages())
    print(f"[poll] {len(convs)} conv(s) recente(s) lue(s) via MCP", flush=True)
    for c in convs:
        fid = c["fan_id"]
        if fid in sent:
            continue
        fbclid = decode_fbclid(c["text"])
        if not fbclid:
            sent.add(fid); continue          # vrai ecriveur mais sans fbclid -> on marque, pas d'envoi
        try:
            res = send_capi(fbclid, c["ts"], fid)
            print(f"[OK] {fid} -> CAPI ({res.get('events_received')} recu)")
            sent.add(fid)
        except Exception as e:
            print(f"[ERR] {fid}: {e}")       # on reessaiera au prochain tour
    save_state(sent)

# ---------- boucle de fond ----------
def loop_forever():
    print(f"Poller demarre - pixel {PIXEL_ID}, event '{EVENT_NAME}', {len(CREATOR_IDS)} bots, toutes les {POLL_SECONDS}s", flush=True)
    while True:
        try: run_once()
        except Exception as e: import traceback; traceback.print_exc(); print("SUBS:", getattr(e, "exceptions", None), flush=True)
        time.sleep(POLL_SECONDS)

# ---------- mini serveur HTTP (exige par Render free = un port ouvert) ----------
def start_health_server():
    import threading
    from http.server import BaseHTTPRequestHandler, HTTPServer
    port = int(os.environ.get("PORT", "10000"))
    class H(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200); self.send_header("Content-Type", "text/plain"); self.end_headers()
            self.wfile.write(b"octavia poller alive")
        def log_message(self, *a): pass
    srv = HTTPServer(("0.0.0.0", port), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    print(f"[health] HTTP up on :{port}", flush=True)

if __name__ == "__main__":
    # Mode test one-shot : un seul passage puis sortie (pour valider dans les logs)
    if os.environ.get("RUN_ONCE", "").strip() in ("1", "true", "yes"):
        print("=== MODE TEST (RUN_ONCE) : un seul passage ===", flush=True)
        run_once()
        print("=== FIN DU PASSAGE TEST ===", flush=True)
        raise SystemExit(0)
    start_health_server()   # garde le web service Render "vivant" (port ouvert)
    loop_forever()
