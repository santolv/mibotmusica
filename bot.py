import asyncio
import array
import math
import sys
import time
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
    # Match the local diagnostic: accept a public SoundCloud track URL or search.
    if query.startswith(("http://", "https://")):
        host = urlparse(query).hostname or ""
        if host == "soundcloud.com" or host.endswith(".soundcloud.com"):
            targets = (("SoundCloud", query),)
        elif host in ("youtube.com", "www.youtube.com", "m.youtube.com", "youtu.be"):
            targets = (("YouTube", query),)
        else:
            raise ValueError("Solo se admiten enlaces públicos de SoundCloud o YouTube.")
    else:
        targets = (("SoundCloud", "scsearch5:" + query), ("YouTube", "ytsearch1:" + query))
    started = time.monotonic()
    for provider, target in targets:
        try:
            with yt_dlp.YoutubeDL(options) as ydl:
                result = ydl.extract_info(target, download=False)
                candidates = result.get("entries", []) if result and "entries" in result else [result]
                for item in candidates:
                    if not item or not item.get("url"):
                        continue
                    if item.get("is_preview") or item.get("has_drm"):
                        continue
                    if item.get("availability") in ("private", "premium_only", "subscriber_only", "needs_auth"):
                        continue
                    if item.get("policy") in ("BLOCK", "SNIP") or item.get("access") in ("blocked", "preview"):
                        continue
                    if urlparse(item["url"]).scheme not in ("http", "https"):
                        continue
                    logging.info("Audio source selected: %s; title=%s; duration=%s; format=%s; search=%.2fs",
                                 provider, item.get("title", "unknown"), item.get("duration"),
                                 item.get("acodec"), time.monotonic() - started)
                    return item["url"], item.get("title") or query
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

# Discord consumes exactly 20 ms of signed 16-bit stereo PCM at 48 kHz
# (3840 bytes per frame). Measure the actual frames passed to its player,
# after applying volume, rather than assuming an opened FFmpeg process works.
class MeasuredPCM(discord.PCMVolumeTransformer):
    def __init__(self, source, volume):
        super().__init__(source, volume=volume)
        self.frames = 0
        self.peak = 0
        self.squares = 0
        self.samples = 0
        self.started = time.monotonic()
        self.intentional_stop = False

    def read(self):
        data = super().read()
        if not data:
            return b""
        if len(data) != 3840:
            raise RuntimeError(f"Trama PCM incompleta: {len(data)} bytes")
        samples = array.array("h", data)
        if sys.byteorder != "little":
            samples.byteswap()
        self.peak = max(self.peak, max(map(abs, samples)))
        self.squares += sum(x*x for x in samples)
        self.samples += len(samples)
        self.frames += 1
        if self.frames == 1:
            logging.info("PCM first frame in %.2fs; 48000 Hz stereo s16le", time.monotonic() - self.started)
        if self.frames % 250 == 0:
            logging.info("PCM supplied to Discord player: %.1fs; peak=%.2f%%; rms=%.2f%%",
                         self.frames / 50, self.peak / 32768 * 100, self.rms_percent)
        return data

    @property
    def rms_percent(self):
        return math.sqrt(self.squares / self.samples) / 32768 * 100 if self.samples else 0.0


def make_pcm(url=None, tone=False):
    # Same input options, audio mapping and PCM format as the successful PC test.
    # FFmpegPCMAudio sets -f s16le -ar 48000 -ac 2 itself.
    before = "-nostdin -rw_timeout 15000000 -reconnect 1 -reconnect_streamed 1 -reconnect_delay_max 5"
    if tone:
        before = "-nostdin -f lavfi"
        url = "sine=frequency=440:sample_rate=48000:duration=5"
    raw = discord.FFmpegPCMAudio(url, before_options=before,
                                options="-map 0:a:0 -vn -acodec pcm_s16le")
    return MeasuredPCM(raw, volume=0.5 if tone else volume)


async def playback_finished(epoch, source, title, exc):
    global current, error
    async with lock:
        if epoch != generation:
            return
        current = None
        if not source.intentional_stop:
            if exc:
                error = f"Error de audio ({title}): {type(exc).__name__}: {exc}"[:300]
            elif not source.frames:
                error = f"FFmpeg no entregó audio para {title}."
            elif not source.peak:
                error = f"Audio PCM silencioso para {title} (comprueba el volumen)."
            if error:
                logging.warning("%s", error)
    await advance()


def start_pcm(vc, source, title):
    global generation, current, error
    generation += 1
    epoch = generation
    def finished(exc):
        logging.info("PCM finished: title=%s; seconds=%.2f; bytes=%s; peak=%.2f%%; rms=%.2f%%; stopped=%s; error=%s",
                     title, source.frames / 50, source.frames * 3840, source.peak / 32768 * 100,
                     source.rms_percent, source.intentional_stop, type(exc).__name__ if exc else "none")
        if loop and not loop.is_closed():
            asyncio.run_coroutine_threadsafe(playback_finished(epoch, source, title, exc), loop)
    try:
        vc.play(source, after=finished)
    except Exception:
        source.cleanup()
        raise
    current = title
    error = ""
    logging.info("Discord PCM playback started: %s", title)


def stop_pcm(vc):
    if isinstance(vc.source, MeasuredPCM):
        vc.source.intentional_stop = True
    vc.stop()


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
                url, title = await asyncio.wait_for(asyncio.to_thread(resolve, track), 45)
                source = make_pcm(url)
                start_pcm(vc, source, title)
                return
            except Exception as exc:
                logging.exception("Could not play track: %s", type(exc).__name__)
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
                        {"pause":vc.pause,"resume":vc.resume,"skip":lambda: stop_pcm(vc)}[cmd]()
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
                    stop_pcm(vc)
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

@tree.command(name="testaudio", description="Reproduce un tono local de 5 segundos para probar Discord")
async def slash_testaudio(interaction: discord.Interaction):
    guild = configured_guild()
    voice = getattr(interaction.user, "voice", None)
    if not guild or interaction.guild_id != guild.id or not voice or not isinstance(voice.channel, discord.VoiceChannel):
        await interaction.response.send_message("Entra primero en un canal de voz del servidor configurado.", ephemeral=True)
        return
    await interaction.response.defer(ephemeral=True)
    try:
        async with lock:
            vc = guild.voice_client
            if vc and vc.is_connected() and vc.channel != voice.channel:
                raise ValueError("Entra en el canal donde está el bot.")
            if not vc or not vc.is_connected():
                vc = await connect_voice(voice.channel)
            if vc.is_playing() or vc.is_paused():
                raise ValueError("Detén o salta la reproducción antes de probar el tono.")
            if not shutil.which("ffmpeg"):
                raise ValueError("FFmpeg no está disponible.")
            start_pcm(vc, make_pcm(tone=True), "Prueba de audio local (440 Hz)")
        await interaction.followup.send("Tono de prueba iniciado (5 segundos). ¿Lo escuchas? Revisa /queue y las líneas PCM de FadeHost.")
    except Exception as exc:
        logging.exception("Local audio test failed")
        await interaction.followup.send(str(exc)[:300] if isinstance(exc, ValueError) else "Falló la prueba de audio. Revisa FadeHost.")


@tree.command(name="queue", description="Muestra la canción, cola y errores")
async def slash_queue(interaction: discord.Interaction):
    guild = configured_guild()
    if not guild or interaction.guild_id != guild.id:
        await interaction.response.send_message("Servidor no configurado.", ephemeral=True)
        return
    preview = "\n".join(list(queue)[:8])
    vc = guild.voice_client
    source = vc.source if vc else None
    pcm = (f"\nPCM: {source.frames / 50:.1f} s | pico {source.peak / 32768 * 100:.1f}% | RMS {source.rms_percent:.1f}%"
           if isinstance(source, MeasuredPCM) else "")
    await interaction.response.send_message((f"Actual: {current or 'Ninguna'}\nCola: {len(queue)}\n{preview}{pcm}\n{error}")[:1900], ephemeral=True, allowed_mentions=discord.AllowedMentions.none())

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
