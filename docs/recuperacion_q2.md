# Recuperación de Q2

Q2 conserva la selección de biografías, los IDs por posición, los manifiestos y
la cobertura de clasificadores. La caché es un grupo configurable de procesos
con un líder Bully y un volumen compartido. Gateway, RabbitMQ y cliente permanecen
vivos en el modelo soportado; los trabajadores pueden reiniciarse con su disco.
No hay replicación entre discos independientes ni garantía ante pérdida del host.

## Flujo y responsabilidades

1. El filtro guarda pedidos y manifiesto antes de confirmar la entrada.
2. El descargador guarda INPUT_ACCEPTED antes del ACK. Un REGISTER idempotente
   asigna un propietario estable por `(client_id, job_id)`; otras réplicas esperan.
3. GET IMAGE consulta el índice por URL. En HIT, el líder conecta por TCP al
   descargador y envía el blob. En MISS, el propietario intenta Wikimedia.
4. Un archivo descargado y su referencia privada se guardan antes de SET IMAGE.
   El líder admite la transferencia en memoria acotada, ACKea la solicitud y
   obtiene el archivo mediante TCP. Solo después del commit durable envía SET_OK.
   El descargador retiene la fuente y reintenta hasta esa respuesta. No existe
   journal de uploads pendientes ni recuperación autónoma de transferencias.
5. RESULT_READY fija el resultado y su plan de frames en el journal privado.
   BEGIN y cada CHUNK se publican con confirmación, leyendo el archivo en bloques.
6. END se publica una vez por el exchange directo durable `q2_result_markers`,
   clave `results.<gateway_id>`, con bindings a `resultados.<gateway_id>` y
   `q2_cache_requests`. La caché consume su copia, valida el descriptor y guarda
   BODY_PUBLISHED antes de ACKear. No consume ni inspecciona la cola del gateway.
7. Tras la confirmación de END, el descargador guarda OUTPUT_PUBLISHED, confirma
   el SET final PUBLISHED_TO_GATEWAY_QUEUE y libera su archivo cuando no tiene usuarios.
8. El gateway ensambla cobertura y bytes en disco, valida tamaño/hash y envía una
   sola imagen por trabajo. El cliente recibe Q2_IMAGE más el cuerpo crudo y guarda
   `images/<sha256>.png`. La extensión conserva los bytes originales; no convierte
   JPEG/GIF a PNG. La fila sigue siendo `[name, article_url, sha256, size]`.

El gateway solo reenvía entrada del cliente y salida del sistema. No genera
consultas de caché, estados, recibos ni CLIENT_DONE internos. Sus ACKs al broker
son confirmaciones de transporte. La finalización conserva Q2Tracker, manifiestos
y cobertura de entrada; una transferencia parcial no acepta una decisión.

## Memoria y transporte

El tamaño total de imagen no tiene límite de política. Cada buffer TCP y chunk
RabbitMQ es acotado (64 KiB por defecto), y los metadatos se limitan por separado.
TCP usa una cabecera y exactamente `size` bytes crudos, sin DATA/END por chunk ni
ACK adicional de aplicación. Los lectores validan el hash incrementalmente.

El gateway guarda cobertura y trabajos de salida en SQLite local con caché acotada,
y bytes en archivos temporales. Los emisores al cliente están separados del
consumidor de resultados; un cliente lento no impide recibir los chunks de otro.
El lock de sesión cubre metadatos y cuerpo completo. Si falla a mitad del cuerpo,
se cierra la sesión; no se inserta un frame ERROR entre los bytes de imagen.

Un disco finito puede llenarse. Los errores de almacenamiento conservan trabajo
pendiente o detienen visiblemente el proceso; nunca se convierten en SKIP.
Los archivos incompletos del gateway no se eliminan por timeout del productor.
Antes de guardar nuevos bytes, el gateway conserva una reserva libre de disco
configurada por `IMAGE_DISK_RESERVE_BYTES` (64 MiB por defecto). Bajo presión,
reencola esos chunks y sigue entregando imágenes completas y liberando sus
archivos. Los duplicados no necesitan otra reserva. Si solo quedan imágenes
incompletas, hay que liberar o ampliar espacio; no se eliminan parciales ya ACKeados.
La misma reserva se verifica antes de iniciar HTTP, recibir un HIT y admitir
un SET nuevo en caché. La falta de espacio antes de HTTP no consume un intento;
la caché responde BUSY y mantiene disponibles lecturas, estados y marcadores.
Es una comprobación de capacidad, no una reserva exclusiva: escrituras concurrentes
todavía pueden agotar el disco y siguen el manejo de errores de infraestructura.

## Reintentos Wikimedia

Solo HTTP usa cinco intentos totales, con esperas de 15, 30, 45 y 60 segundos.
WIKIMEDIA_ATTEMPT_STARTED se registra antes de iniciar el intento;
WIKIMEDIA_ATTEMPT_FAILED guarda el próximo instante elegible. Un comienzo ambiguo
interrumpido por crash consume conservadoramente ese intento. Un archivo completo
ya referenciado se reutiliza antes de volver a HTTP.

Timeouts de lectura, conexiones, truncamientos, 429 y 5xx son transitorios. Los
fallos permanentes pueden seleccionar SKIP antes. El quinto fallo transitorio
selecciona `wikimedia_attempts_exhausted`. Las lecturas progresivas no tienen un
plazo total corto. Los reintentos de GET/SET, TCP y publicación son independientes.
Un error de disco conocido se registra como infraestructura; recuperar no lo
transforma en agotamiento de HTTP ni autoriza un sexto intento.

## Liderazgo y commits

`IMAGE_CACHE_AMOUNT` configura el grupo; `IMAGE_DOWNLOADER_AMOUNT` es independiente.
Bully reutiliza el núcleo de elección de los monitores. El líder electo debe
adquirir un `flock` exclusivo del inode estable `leader.lock` antes de construir
los logs, recuperar, transferir o escribir. Las demás réplicas no acceden al estado.
Una generación durable de líder no es necesaria: el lock excluye escritores y
un request_id nuevo identifica cada intento vivo de RPC/TCP.

La democión cancela conexiones, detiene el consumidor y une todos los trabajadores
antes de liberar el lock. SIGSTOP conserva el lock: el monitor debe matar/reiniciar
al proceso para permitir takeover. Un watchdog detecta falta de progreso del
estado o transferencias y termina el proceso sin liberar anticipadamente recursos.

Después de validar configuración y almacenamiento local, la caché responde al
heartbeat con `recuperando` mientras declara las colas RabbitMQ. Si ese arranque
falla, cierra el heartbeat y los recursos abiertos. Los monitores mantienen una
gracia independiente del último PONG y limitan las solicitudes de reinicio; sus
valores se configuran con `MONITOR_*` en el host, sin alterar los tiempos Bully
de la caché. `make down` detiene la supervisión antes de detener trabajadores.

El blob se escribe temporalmente, se valida, se hace fsync, rename y fsync del
directorio antes de BLOB_COMMITTED. Ese registro incluye identidad de operación,
fingerprint y decisión de URL; reconstruye SET_OK si se perdió la respuesta.
La primera versión comprometida de una URL permanece; los blobs son inmutables.
Los parciales y huérfanos no son HIT. GETs y respuestas reconstruibles no se journalizan.
Mientras un SET sigue transfiriendo o haciendo commit, un reintento con otro
request_id recibe BUSY; no vuelve a copiar la misma operación en paralelo.

Un único consumidor exclusivo recibe GET, SET y END en `q2_cache_requests`.
La cola y el consumidor son distintos conceptos: la cola es durable y no exclusiva.
Las transferencias usan un pool acotado fuera del bucle de metadatos. Aunque se
pause la admisión, el bucle procesa terminaciones para liberar capacidad.

## Recuperación y duplicados

| Evidencia durable | Acción del descargador |
|---|---|
| Caché PUBLISHED_TO_GATEWAY_QUEUE | Resolver localmente; no reenviar. |
| OUTPUT_PUBLISHED privado | Repetir solo el SET final de caché. |
| BODY_PUBLISHED coincidente con RESULT_READY | Reenviar solo END, confirmar y completar ambos registros finales. |
| RESULT_READY sin prueba de publicación | Reenviar el mismo BEGIN/CHUNK/END, o el mismo SKIP. |
| SET incompleto aunque su solicitud fue ACKeada | Reintentar desde fuente/journal privado. |
| Blob comprometido, respuesta perdida | Reconstruir SET_OK desde BLOB_COMMITTED. |
| GET interrumpido | Descartar parcial y reintentar con request_id nuevo. |

BODY_PUBLISHED demuestra las confirmaciones anteriores de BEGIN/CHUNK, no que
END llegó al gateway. Un destino puede aceptar END y otro rechazarlo. La prueba
incluye identidad, resultado, tamaño/hash y fingerprint que cubre destino y plan
de frames. Un marcador tardío no rebaja un estado final. El backlog puede retrasar
su observación: ausencia significa desconocido y permite replay, nunca prueba de
no publicación. El gateway sigue deduplicando frames y trabajos completos.

Las colas/bindings se declaran antes de publicar. No configurar TTL, auto-delete,
purges o overflow que descarten silenciosamente resultados activos. `mandatory`
solo detecta ausencia de rutas; no demuestra por sí solo que ambos destinos existen.

## Operación y despliegue

- Cada arranque de caché comprueba `volume.json`. Si es válido, reutiliza el volumen
  sin tomar el lock de un líder activo; si el volumen está vacío, lo inicializa
  bajo el lock y publica el marcador atómicamente. Las réplicas coordinan este
  primer arranque. No se requiere un comando previo en Make, Docker Compose ni
  reinicios; `make init-cache` queda como opción manual idempotente.
- El arranque normal exige el montaje `.state/q2_cache:/data/cache`. Rechaza un
  marcador inválido o un directorio con datos sin marcador. Los descargadores solo
  montan su estado privado `.state/image_downloader_N`.
- Desplegar coordinadamente entre ejecuciones. No reinterpretar journals antiguos
  ni mezclar el protocolo JSON de imágenes viejo con Q2 v2. Preservar el estado
  anterior hasta terminar los trabajos que lo necesitan.
- Retener metadatos de deduplicación y marcas terminales. No hay limpieza por
  CLIENT_DONE, compactación automática ni herramienta nueva de retiro por cliente.
  El mantenimiento se realiza sobre un despliegue completamente detenido y drenado.
  No borrar estado necesario para mensajes o publicaciones pendientes.
- Los monitores y chaos monkey incluyen `image_cache_N`; las cachés no acceden al
  socket de Docker. Heartbeat usa 9000/UDP, Bully caché 9001/UDP y TCP del descargador 9100.

Para consultar la ocupación de archivos y journals sin modificar el estado:
`du -sh .state/q2_cache .state/image_downloader_*`.

## Validación

Los tests de componentes cubren contratos binarios, archivos mayores de 64 MiB,
metadatos con tamaños mayores de 4 GiB, corrupción/truncamiento, cinco intentos,
backoff recuperado, aislamiento de fallos de caché, deduplicación y publicación
END-only. Los tests de estado validan el lock antes del replay, fuentes durables,
commit antes de SET_OK y observación antes del ACK.

`make test-q2-recovery` ejecuta procesos y RabbitMQ aislados con HTTP determinista
y fallos inyectados, incluyendo una imagen de más de 64 MiB. Para verificar además
el SIGSTOP con el monitor y DockerRestarter reales, ejecutar
`python3 -m tests.run_q2_freeze_check` (o agregar `--no-build` con imágenes actuales).
La prueba usa contenedores, red y volumen propios, verifica un único flock y
consumidor antes/después del reinicio `/restart?t=0`, y conserva un trabajo durable.
`make test-q2-live` comprueba caché fría/caliente con HTTP real;
`make test-reduced` y `make test-full` incluyen el nuevo grupo y su inicialización.
Esas corridas con Wikimedia/dataset son opt-in, no una afirmación de que cada
entorno haya ejecutado todos los escenarios.
