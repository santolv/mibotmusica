# Mi bot música
Bot privado para un servidor Discord con panel web. Python 3.11+ y FFmpeg en PATH.

## Configuración
1. Crea una aplicación en https://discord.com/developers/applications y crea su bot. Copia el token exclusivamente a las variables privadas de FadeHost.
2. Activa modo desarrollador en Discord, copia el ID del servidor.
3. Para importar playlists crea una aplicación en https://developer.spotify.com/dashboard. El acceso a playlists depende de los permisos y restricciones vigentes de Spotify.
4. Sube/clona estos archivos en FadeHost. Instala con `python -m pip install -r requirements.txt`. Comando de inicio: `python bot.py`.
5. Configura las variables de entorno DISCORD_TOKEN, DISCORD_GUILD_ID, PANEL_PASSWORD (16 caracteres mínimo), SPOTIFY_CLIENT_ID, SPOTIFY_CLIENT_SECRET y PORT (puerto asignado por el hosting, por defecto 8080).
6. Habilita el endpoint web HTTPS del hosting. Abre la URL, usuario admin y contraseña PANEL_PASSWORD. No uses HTTP público.
7. Pulsa Invitar bot a Discord y selecciona el servidor configurado. Selecciona un canal de voz en la web y pulsa Conectar. Importa una playlist o añade una canción.

No necesita intent privilegiado ni permiso administrador. No publiques los tokens.
La cola se guarda en memoria y se pierde al reiniciar. El panel controla un único servidor y usa autenticación HTTP Basic sobre HTTPS. Spotify solo aporta metadatos. La búsqueda de YouTube es aproximada y puede fallar por restricciones del proveedor, del alojamiento o cambios de API; usa solo fuentes cuyo acceso y reproducción estén autorizados. No intenta eludir bloqueos. El funcionamiento de voz, DAVE, FFmpeg y el puerto público debe probarse en el alojamiento real. No se garantiza compatibilidad con el plan gratuito.
