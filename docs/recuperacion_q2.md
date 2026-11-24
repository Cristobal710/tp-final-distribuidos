# Recuperación de Q2

Q2 conserva trabajo y resultados en un journal privado por réplica. Se mantienen
las colas compartidas `bio` e `imagenes`, la caché compartida y el protocolo TCP
del cliente. El gateway, RabbitMQ y el cliente no se caen; cada worker vuelve con
su identidad y disco. Q3–Q5 todavía no tienen este protocolo de recuperación.

## Identidades y finalización

El filtro selecciona biografías en orden de entrada. Para `b7:b` asigna
`b7:b:i0`, `b7:b:i1`, etc. antes de partir pedidos `b7:b:p0`, `b7:b:p1`.
Dos artículos con la misma URL siguen siendo trabajos distintos. Cada entrada
produce exactamente un manifiesto `b7:b:manifest` con `bio_id` y `jobs`, incluso
si `jobs=0`. Un trabajo individual que no cabe en el límite del pedido detiene
el filtro sin ACK ni commit parcial; no puede desaparecer del manifiesto.

El filtro guarda entrada, firma de contenido, configuración, pedidos completos
y manifiesto en un solo `INPUT_COMMITTED` antes del ACK. Otro hilo publica las
salidas y registra `OUTPUT_CONFIRMED` después de cada confirmación del broker.
Los EOF/LATE_EOF del clasificador se guardan y reenvían a resultados con
`query=2` y `stage=classifier`, conservando origen, identidad y listas de IDs.
Los filtros y descargadores no generan EOF propios para Q2.

`Q2Tracker` termina cuando conoce todos los clasificadores, la cobertura exacta
de `b0` a `b<total-1>`, un manifiesto por biografía declarada y una decisión por
posición del manifiesto. Los duplicados no aumentan cobertura. Las decisiones
pueden preceder al manifiesto; su pertenencia se valida cuando llega información
adicional. Los conteos enormes no generan conjuntos de posiciones esperadas.

El primer resultado terminal válido gana: `success` entrega una fila con los
bytes originales; `skip` conserva la decisión sin mandar una fila vacía al
cliente. Ningún resultado posterior reemplaza al primero, aunque traiga otros
bytes. El envío TCP y el registro de esa decisión se serializan bajo el lock de
la sesión. Una entrega fallida marca la sesión como fallida, sin resolución
positiva. Las decisiones se retienen después de `QUERY_DONE` hasta `ALL_DONE`.

## Descargador

La entrada guarda el pedido completo y sus IDs en `INPUT_ACCEPTED` antes del
ACK. Por defecto acepta dos pedidos no resueltos. El consumidor de datos pausa
su suscripción antes del ACK que agotaría capacidad, mientras continúa atendiendo
RabbitMQ. El consumidor de control y el heartbeat permanecen activos.

Un único hilo consulta estado, descarga, guarda, publica y confirma. Tiene como
máximo una salida pendiente y no empieza otra descarga hasta resolverla. La
capacidad de un pedido se libera cuando todos sus trabajos están resueltos por
el gateway o sus salidas tienen confirmación durable del broker.

| Estado recuperado | Acción |
|---|---|
| Trabajo sin decisión local | Consulta al gateway antes de caché o HTTP. |
| `RESOLVED` | Guarda `JOB_RESOLVED`; no descarga ni publica. |
| `MISSING` | Lee caché o inicia una descarga HTTP completa. |
| `UNKNOWN_CLIENT` / `FAILED` | Suspende ese cliente y conserva su trabajo; puede elegir otro cliente. |
| Timeout de consulta | Reintenta la misma correlación; nunca supone `MISSING`. |
| `IMAGE_COMPLETED` sin confirmación | Publica directamente los bytes guardados; no consulta ni descarga. |
| `OUTPUT_CONFIRMED` | No republica; elimina cualquier payload sobrante. |
| `CLIENT_DONE` | Retira el trabajo del cliente y termina su limpieza. |

Las consultas viajan por `resultados.<gateway>` y las respuestas por
`control_image_downloader.<id>`. El gateway valida el ID del descargador y usa
su hilo de publicación de control; no acepta una ruta arbitraria. Los reintentos
se agrupan por correlación y una publicación vieja no elimina una respuesta nueva.

Un éxito se serializa en fragmentos, con límites para los bytes crudos y para
los mensajes interno y externo. El payload privado se escribe completo, se
sincroniza, se renombra y se sincroniza el directorio antes de guardar su ruta,
tamaño y SHA-256 en `IMAGE_COMPLETED`. La confirmación del broker se guarda antes
de borrar el archivo. La recuperación valida los archivos pendientes, elimina
huérfanos y temporales, y falla ante un payload pendiente ausente o corrupto.
La caché compartida nunca reemplaza al payload privado de una salida guardada.

HTTP conserva los reintentos de timeouts, errores de conexión, 429 y 5xx con
backoff y `Retry-After`; revisa la caché antes de cada intento nuevo. No retoma
bytes parciales ni usa `Range`. Errores permanentes y resultados demasiado
grandes producen `skip`. Cancelaciones, errores inesperados y errores de disco
no crean decisiones terminales. Un reintento HTTP transitorio puede continuar
indefinidamente y mantener abierta Q2.

## Cierre, configuración y despliegue

Tras enviar correctamente `ALL_DONE`, el gateway retiene una marca de éxito y
publica `CLIENT_DONE` a clasificadores, filtros y descargadores. Cada Q2 worker
guarda ese control antes de su ACK y cancela trabajo activo. El hilo emisor o de
trabajo espera el retorno de la operación activa antes de terminar el journal
y borrar payloads. `RecoveryLog.finish` conserva una marca terminal antes de
eliminar registros: Q2 puede retirar salidas pendientes por `CLIENT_DONE` y
resolver trabajos por evidencia del gateway sin inventar confirmaciones.
SIGTERM conserva el trabajo de clientes activos para el siguiente arranque.

| Configuración | Valor por defecto |
|---|---|
| `DATA_DIR` | `/data`, montaje privado `.state/<worker>` |
| `OUTBOX_MAX_PENDING_BYTES` | 67108864; en downloader debe admitir un resultado máximo |
| `MAX_PENDING_BATCHES` | 2, descargador |
| `Q2_STATUS_RETRY_SECONDS` | 5, finito y positivo |
| `MAX_RESULT_BYTES` | 67108864 |
| `IMAGE_CACHE_DIR` | `/cache/q2`, montaje compartido `.cache/q2` |

Los filtros de una ejecución deben compartir límites de particionado y rutas.
La recuperación rechaza cambios de formato o configuración de un cliente
activo. Desplegar entre ejecuciones, sin mezclar protocolos Q2 viejos y nuevos
ni purgar colas o journals activos. Un trabajo ya reconocido y guardado en un
disco privado espera a esa réplica, salvo que otra haya recibido un duplicado.

## Validación

`python3 -m tests.run_q2_recovery_check` usa un broker aislado, los entry points
reales, HTTP local y SIGKILL en límites de commit, payload, ACK y confirmación.
Los tests de componentes cubren órdenes de llegada, decisiones conflictivas,
capacidad, errores de disco y carreras de cierre. `make test-reduced` comprueba
las cinco consultas y `make test-q2-live` comprueba HTTP real y reutilización de
una instantánea de caché. Todos los runners usan estado privado por ejecución;
la suite de 2 GB permanece opt-in.
