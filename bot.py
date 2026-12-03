import asyncio
import os
import secrets
import re
import logging
from collections import deque
from urllib.parse import urlparse
import discord
from discord import app_commands
import shutil
from aiohttp import web, ClientSession, ClientTimeout
import yt_dlp

logging.basicConfig(level=logging.INFO)
TOKEN = os.environ["DISCORD_TOKEN"]
PASSWORD = os.getenv("PANEL_PASSWORD", "")
if len(PASSWORD) < 16:
    logging.warning("Panel locked: configure PANEL_PASSWORD (minimum 16 characters)")
GUILD = int(os.getenv("DISCORD_GUILD_ID") or "0")
PORT = int(os.getenv("PORT", os.getenv("SERVER_PORT", "8080")))
bot = discord.Client(intents=discord.Intents(guilds=True, voice_states=True))
tree = app_commands.CommandTree(bot)
synced = set()
queue = deque()
current = None
volume = 0.5
lock = asyncio.Lock()
generation = 0
error = ""
loop = None

# Public, authorized streams only. Never request DRM formats or login cookies.
def resolve(query):
    options = {"format": "bestaudio/best", "quiet": True,
               "noplaylist": True, "socket_timeout": 5,
               "extractor_retries": 0, "retries": 0,
               "ignoreerrors": True, "lazy_playlist": True}
    for provider, prefix in (("SoundCloud", "scsearch5:"), ("YouTube", "ytsearch1:")):
        try:
            with yt_dlp.YoutubeDL(options) as ydl:
                result = ydl.extract_info(prefix + query, download=False)
                for item in (result or {}).get("entries", []):
                    if not item or not item.get("url"):
                        continue
                    if item.get("is_preview") or item.get("has_drm"):
                        continue
                    if item.get("availability") in ("private", "premium_only", "subscriber_only", "needs_auth"):
                        continue
                    if item.get("policy") in ("BLOCK", "SNIP") or item.get("access") in ("blocked", "preview"):
                        continue
                    logging.info("Audio source selected: %s; title=%s", provider, item.get("title", "unknown"))
                    return item["url"]
        except Exception as exc:
            logging.warning("Audio source %s unavailable: %s", provider, type(exc).__name__)
    raise ValueError("No se encontró una versión accesible sin iniciar sesión.")

def configured_guild():
    if GUILD:
        return bot.get_guild(GUILD)
    return bot.guilds[0] if len(bot.guilds) == 1 else None

@bot.event
async def on_ready():
    logging.info("Discord connected: %s", bot.user)
    guild = configured_guild()
    if guild and guild.id not in synced:
        await sync_commands(guild)
    logging.info("FFmpeg available: %s", bool(shutil.which("ffmpeg")))

async def sync_commands(guild):
    try:
        tree.copy_global_to(guild=guild)
        commands = await tree.sync(guild=guild)
        synced.add(guild.id)
        logging.info("Registered %s Discord commands in %s", len(commands), guild.id)
    except Exception:
        logging.exception("Discord command registration failed")

@bot.event
async def on_guild_join(guild):
    if configured_guild() == guild:
        await sync_commands(guild)

class DiagnosticVoiceClient(discord.VoiceClient):
    async def on_voice_state_update(self, data):
        logging.info("Voice gateway state received: channel=%s", data.get("channel_id"))
        await super().on_voice_state_update(data)

    async def on_voice_server_update(self, data):
        logging.info("Voice gateway server update received: endpoint_available=%s", bool(data.get("endpoint")))
        await super().on_voice_server_update(data)

async def connect_voice(channel):
    guild = channel.guild
    me = guild.me
    if me is None:
        raise ValueError("Discord todavía no ha cargado los datos del bot.")
    perms = channel.permissions_for(me)
    logging.info("Voice preflight: guild=%s channel=%s view=%s connect=%s speak=%s members=%s limit=%s", guild.id, channel.id, perms.view_channel, perms.connect, perms.speak, len(channel.members), channel.user_limit)
    if not perms.view_channel or not perms.connect or not perms.speak:
        raise ValueError("Al bot le faltan permisos Ver canal, Conectar o Hablar en este canal.")
    if channel.user_limit and len(channel.members) >= channel.user_limit and not perms.move_members and me not in channel.members:
        raise ValueError("Canal lleno. Prueba otro canal de voz sin límite.")
    existing = guild.voice_client
    if existing and existing.is_connected():
        if existing.channel != channel:
            await existing.move_to(channel, timeout=60)
        return existing
    if existing:
        await existing.disconnect(force=True)
    for attempt in range(2):
        try:
            logging.info("Voice connection attempt %s/2", attempt+1)
            vc = await channel.connect(cls=DiagnosticVoiceClient, self_deaf=True, timeout=45, reconnect=False)
            logging.info("Voice connection established")
            return vc
        except asyncio.TimeoutError:
            logging.warning("Voice handshake timeout on attempt %s", attempt+1)
            stale = guild.voice_client
            if stale:
                await stale.disconnect(force=True)
            if attempt == 0:
                await asyncio.sleep(3)
    raise ValueError("Discord no completó la conexión de voz tras dos intentos. Revisa los permisos, prueba otro canal y consulta en FadeHost las líneas Voice gateway state/server update.")

async def advance():
    global current, error
    async with lock:
        guild = configured_guild()
        vc = guild.voice_client if guild else None
        if not vc or not vc.is_connected() or vc.is_playing() or vc.is_paused():
            return
        current = None
        if not shutil.which("ffmpeg"):
            error = "FFmpeg no está instalado en FadeHost"
            return
        attempts = 0
        while queue and attempts < 3:
            attempts += 1
            track = queue.popleft()
            try:
                url = await asyncio.wait_for(asyncio.to_thread(resolve, track), 45)
                source = discord.FFmpegPCMAudio(url, before_options="-nostdin -reconnect 1 -reconnect_streamed 1 -reconnect_delay_max 5", options="-vn")
                source = discord.PCMVolumeTransformer(source, volume=volume)
                epoch = generation
                def finished(exc):
                    if exc:
                        logging.warning("Playback failed: %s", exc)
                    if epoch == generation:
                        asyncio.run_coroutine_threadsafe(advance(), loop)
                vc.play(source, after=finished)
                current = track
                error = ""
                return
            except Exception as exc:
                logging.warning("Could not play track: %s", type(exc).__name__)
                error = "No se pudo reproducir: " + track + ". " + (str(exc) if isinstance(exc, ValueError) else "Error de conexión o reproducción.")
        if queue:
            error += " Cola conservada; usa /retry para continuar."

async def spotify_tracks(link):
    match = re.fullmatch(r"https://open\.spotify\.com/playlist/([A-Za-z0-9]+)(?:\?[^#]*)?", link)
    if not match:
        raise ValueError("Enlace de playlist inválido")
    if not os.getenv("SPOTIFY_CLIENT_ID") or not os.getenv("SPOTIFY_CLIENT_SECRET"):
        raise ValueError("Configura SPOTIFY_CLIENT_ID y SPOTIFY_CLIENT_SECRET para importar Spotify")
    async with ClientSession(timeout=ClientTimeout(total=30)) as session:
        async with session.post("https://accounts.spotify.com/api/token", data={"grant_type":"client_credentials"}, auth=__import__("aiohttp").BasicAuth(os.environ["SPOTIFY_CLIENT_ID"], os.environ["SPOTIFY_CLIENT_SECRET"])) as response:
            response.raise_for_status()
            token = (await response.json())["access_token"]
        url = "https://api.spotify.com/v1/playlists/" + match.group(1) + "/items"
        tracks = []
        while url and len(tracks) < 500:
            if urlparse(url).netloc != "api.spotify.com":
                raise ValueError("Invalid Spotify pagination")
            async with session.get(url, headers={"Authorization":"Bearer " + token}) as response:
                response.raise_for_status()
                data = await response.json()
            for row in data.get("items", []):
                t = row.get("item") or row.get("track")
                if t and t.get("name") and t.get("artists") and not t.get("is_local"):
                    tracks.append(t["name"] + " " + " ".join(a["name"] for a in t["artists"]))
            url = data.get("next")
        return tracks[:500]

@web.middleware
async def auth(request, handler):
    if request.path == "/health":
        return await handler(request)
    if len(PASSWORD) < 16:
        return web.Response(status=503, text="Panel bloqueado: configura PANEL_PASSWORD en FadeHost.")
    import base64
    expected = "Basic " + base64.b64encode(("admin:" + PASSWORD).encode()).decode()
    if not secrets.compare_digest(request.headers.get("Authorization", ""), expected):
        return web.Response(status=401, headers={"WWW-Authenticate": 'Basic realm="Music Bot"'})
    if request.method == "POST" and request.content_type != "application/json":
        return web.Response(status=415)
    response = await handler(request)
    response.headers["Cache-Control"] = "no-store"
    return response

async def status(request):
    guild = configured_guild()
    vc = guild.voice_client if guild else None
    return web.json_response({"ready":bot.is_ready(), "invite":discord.utils.oauth_url(bot.user.id, permissions=discord.Permissions(connect=True,speak=True,view_channel=True), scopes=("bot","applications.commands")) if bot.user else None, "channels":[{"id":str(c.id),"name":c.name} for c in guild.voice_channels] if guild else [], "channel":str(vc.channel.id) if vc and vc.channel else None, "current":current, "queue":list(queue), "paused":bool(vc and vc.is_paused()), "volume":volume, "error":error})

async def action(request):
    global volume, generation, current
    guild = configured_guild()
    if not guild:
        return web.json_response({"error":"Invita el bot al servidor configurado"},status=409)
    data = await request.json()
    cmd = data.get("action")
    try:
        if cmd == "import":
            tracks = await spotify_tracks(str(data.get("url","")))
            async with lock:
                queue.extend(tracks[:max(0,500-len(queue))])
        else:
            async with lock:
                vc = guild.voice_client
                if cmd == "join":
                    channel = guild.get_channel(int(data["channel"]))
                    if not isinstance(channel, discord.VoiceChannel):
                        raise ValueError("Canal inválido")
                    await connect_voice(channel)
                elif cmd == "add":
                    query = str(data.get("query","")).strip()
                    if not query or len(query)>200 or len(queue)>=500:
                        raise ValueError("Búsqueda inválida o cola llena")
                    queue.append(query)
                elif cmd == "shuffle":
                    import random
                    items = list(queue)
                    random.shuffle(items)
                    queue.clear()
                    queue.extend(items)
                elif cmd == "clear":
                    queue.clear()
                elif cmd == "volume":
                    volume = max(0,min(1,float(data["value"])))
                    if vc and isinstance(vc.source, discord.PCMVolumeTransformer):
                        vc.source.volume = volume
                elif cmd == "leave":
                    generation += 1
                    if vc:
                        await vc.disconnect(force=True)
                    current = None
                elif cmd in ("pause","resume","skip"):
                    if vc:
                        {"pause":vc.pause,"resume":vc.resume,"skip":vc.stop}[cmd]()
                else:
                    raise ValueError("Acción desconocida")
        if cmd in ("join","add","import","skip"):
            asyncio.create_task(advance())
        return web.json_response({"ok":True})
    except Exception as exc:
        logging.warning("Action %s failed: %s", cmd, type(exc).__name__)
        return web.json_response({"error":str(exc) if isinstance(exc, ValueError) else "Error de conexión o proveedor; consulta los logs"},status=400)

async def discord_control(interaction, cmd, **data):
    guild = configured_guild()
    if not guild or interaction.guild_id != guild.id:
        await interaction.response.send_message("Servidor no configurado.", ephemeral=True)
        return
    member = interaction.user
    voice = getattr(member, "voice", None)
    if not voice or not isinstance(voice.channel, discord.VoiceChannel):
        await interaction.response.send_message("Entra primero en un canal de voz.", ephemeral=True)
        return
    await interaction.response.defer(ephemeral=True)
    try:
        if cmd in ("play", "playlist", "join"):
            tracks = await spotify_tracks(data["link"]) if cmd == "playlist" else ([data["query"].strip()] if cmd == "play" else [])
            async with lock:
                vc = guild.voice_client
                if vc and vc.is_connected() and vc.channel != voice.channel:
                    raise ValueError("Entra en el canal donde está el bot.")
                if not vc or not vc.is_connected():
                    await connect_voice(voice.channel)
                if len(queue) + len(tracks) > 500:
                    raise ValueError("Cola llena (máximo 500).")
                queue.extend(tracks)
            asyncio.create_task(advance())
            await interaction.followup.send("Conectado." if cmd == "join" else f"Añadidas {len(tracks)} canciones. Usa /queue para ver el estado.")
        else:
            global current, generation
            async with lock:
                vc = guild.voice_client
                if not vc or vc.channel != voice.channel:
                    raise ValueError("Debes estar en el canal del bot.")
                if cmd == "skip":
                    vc.stop()
                elif cmd == "pause":
                    vc.pause()
                elif cmd == "resume":
                    vc.resume()
                elif cmd == "leave":
                    generation += 1
                    queue.clear()
                    current = None
                    await vc.disconnect(force=True)
            await interaction.followup.send("Acción realizada.")
    except Exception as exc:
        logging.exception("Discord command failed")
        await interaction.followup.send(str(exc)[:300] if isinstance(exc, ValueError) else "Error de conexión o proveedor. Consulta la consola de FadeHost.")

@tree.command(name="join", description="Conecta el bot a tu canal de voz")
async def slash_join(interaction: discord.Interaction):
    await discord_control(interaction, "join")

@tree.command(name="play", description="Busca y añade una canción")
async def slash_play(interaction: discord.Interaction, cancion: str):
    if not cancion.strip() or len(cancion)>200:
        await interaction.response.send_message("Nombre inválido.", ephemeral=True)
        return
    await discord_control(interaction, "play", query=cancion)

@tree.command(name="playlist", description="Importa una playlist de Spotify")
async def slash_playlist(interaction: discord.Interaction, enlace: str):
    await discord_control(interaction, "playlist", link=enlace)

@tree.command(name="pause", description="Pausa la música")
async def slash_pause(interaction: discord.Interaction):
    await discord_control(interaction, "pause")

@tree.command(name="resume", description="Reanuda la música")
async def slash_resume(interaction: discord.Interaction):
    await discord_control(interaction, "resume")

@tree.command(name="skip", description="Salta la canción")
async def slash_skip(interaction: discord.Interaction):
    await discord_control(interaction, "skip")

@tree.command(name="leave", description="Desconecta el bot y vacía la cola")
async def slash_leave(interaction: discord.Interaction):
    await discord_control(interaction, "leave")

@tree.command(name="retry", description="Reintenta continuar la cola pendiente")
async def slash_retry(interaction: discord.Interaction):
    guild = configured_guild()
    vc = guild.voice_client if guild else None
    voice = getattr(interaction.user, "voice", None)
    if not guild or interaction.guild_id != guild.id or not vc or not voice or voice.channel != vc.channel:
        await interaction.response.send_message("Entra en el canal del bot.", ephemeral=True)
        return
    await interaction.response.send_message("Reintentando cola pendiente.", ephemeral=True)
    asyncio.create_task(advance())

@tree.command(name="queue", description="Muestra la canción, cola y errores")
async def slash_queue(interaction: discord.Interaction):
    guild = configured_guild()
    if not guild or interaction.guild_id != guild.id:
        await interaction.response.send_message("Servidor no configurado.", ephemeral=True)
        return
    preview = "\n".join(list(queue)[:8])
    await interaction.response.send_message((f"Actual: {current or 'Ninguna'}\nCola: {len(queue)}\n{preview}\n{error}")[:1900], ephemeral=True, allowed_mentions=discord.AllowedMentions.none())

async def index(request):
    return web.FileResponse(os.path.join(os.path.dirname(__file__), "index.html"))

async def health(request):
    return web.Response(text="ok")

async def main():
    global loop
    loop = asyncio.get_running_loop()
    app = web.Application(middlewares=[auth], client_max_size=16384)
    app.router.add_get("/", index)
    app.router.add_get("/api/status",status)
    app.router.add_post("/api/action",action)
    app.router.add_get("/health", health)
    runner = web.AppRunner(app)
    await runner.setup()
    try:
        await web.TCPSite(runner,"0.0.0.0",PORT).start()
        logging.info("Web panel listening on 0.0.0.0:%s; health endpoint /health", PORT)
    except OSError:
        logging.exception("Web listener failed; Discord commands will remain available")
    try:
        await bot.start(TOKEN)
    finally:
        await runner.cleanup()
        await bot.close()

if __name__ == "__main__":
    asyncio.run(main())
