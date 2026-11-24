# Recuperación de Q1 y colas de control

## Alcance

El clasificador persiste su estado y las salidas de las tres ramas (`texto`,
`bio`, Q1) antes de confirmar una entrada. El gateway cierra Q1 por conjuntos de
ids y descarta sus resultados duplicados. Q2–Q5 todavía necesitan migrar sus
propios estados, trackers y deduplicación; esta implementación no hace que toda
la cadena tolere fallas. Los monitores existentes reinician las réplicas.

Se mantienen los supuestos del proyecto: gateway y RabbitMQ no caen, toda
réplica vuelve con su identidad y disco, y un `client_id` identifica una sola
ejecución. Hay un solo proceso escritor por directorio. Cambiar la cantidad de
réplicas durante una ejecución no está soportado.

## Interfaz y almacenamiento

`RecoveryLog` tiene solamente `recover()`, `append(client_id, record)` y
`finish(client_id)`. El nodo define los registros y cómo reconstruir su estado.
`JsonlRecoveryLog` implementa la persistencia; `OutputQueue` usa ese mismo log
para reconstruir y confirmar las salidas. No hay dos archivos que deban
comprometerse atómicamente por cada entrada.

Cada clasificador monta `./.state/classifier_<id>:/data`. `DATA_DIR` selecciona
el directorio. Cada archivo `<sha256(client_id)>.jsonl` tiene registros con este
formato (el checksum mostrado es ilustrativo):

```json
{"data":{"version":1,"sequence":0,"client_id":"c1","record":{"type":"INPUT_COMMITTED","input":["data","b0"],"gateway_id":0,"state":{"batch_id":"b0","sent":{"texto":[],"bio":[],"resultados":["b0:q1"]}},"outputs":[{"msg_id":"b0:q1","destination":"resultados.0","body":"{\"type\":5,\"client_id\":\"c1\",\"gateway_id\":0,\"query\":1,\"msg_id\":\"b0:q1\",\"rows\":[[\"url\",123]]}"}]}},"sha256":"<checksum>"}
{"data":{"version":1,"sequence":1,"client_id":"c1","record":{"type":"OUTPUT_CONFIRMED","msg_id":"b0:q1","destination":"resultados.0"}},"sha256":"<checksum>"}
```

El delimitador es un salto de línea; JSON escapa los saltos dentro del contenido.
El checksum cubre los datos canónicos, incluida la secuencia. Cada escritura
termina con `flush`/`fsync` y se sincroniza el directorio. La recuperación trunca
únicamente una última línea sin terminar. Una línea completa corrupta o una
secuencia interrumpida detienen el nodo: no se omiten registros comprometidos.
Este formato detecta corrupción de registros, no pérdida completa del disco ni
la desaparición de un sufijo entero del archivo; eso queda fuera del supuesto.
Hay que consumir `recover()` completo antes de escribir.

## Entrada y salida

1. Verificar cliente terminado e identidad `(fuente, msg_id)` ya procesada.
2. Clasificar y preparar el cambio de estado y los cuerpos completos de salida.
3. Agregar un solo `INPUT_COMMITTED` y esperar su persistencia.
4. Aplicar el cambio en memoria y agregar las salidas a la outbox.
5. Hacer ACK de la entrega actual. No existe una confirmación del ACK de consumo.
6. El hilo emisor publica la primera salida guardada y espera publisher confirm.
7. Guardar `OUTPUT_CONFIRMED` duraderamente y recién entonces quitar esa salida.

Los consumidores y el emisor tienen conexiones propias. Un lock serializa el
estado, journal y outbox, sin mantenerse durante las publicaciones. Las
conexiones consumidoras se abren después de la recuperación; el heartbeat indica
`recuperando` mientras se reproduce el journal. El emisor arranca aunque no haya
ninguna entrada nueva.

`OutputQueue.apply(client_id, record)` aplica un registro ya durable, también
durante replay. `peek()` no retira; `confirm(client_id, msg_id, destination)`
persiste antes de retirar. Cada destino del broadcast tiene su confirmación.
El cuerpo y el id de un reintento son exactamente los guardados.

`OUTBOX_MAX_PENDING_BYTES` vale 64 MiB por defecto. Al alcanzarlo se difiere una
entrega por consumidor (`prefetch=1`), retornando al loop de RabbitMQ para
atender heartbeats. El emisor sigue trabajando y reanuda las entregas desde sus
hilos consumidores. Es un umbral: se admite un commit completo que lo sobrepase,
y los ids de deduplicación y el historial en disco no cuentan en este límite.
El historial se conserva hasta finalizar el cliente; no hay compactación aún.

| Punto de caída | Comportamiento al volver |
|---|---|
| Antes de un commit completo | RabbitMQ reentrega; se vuelve a clasificar |
| Después del commit, antes del ACK | Replay restaura estado y salidas; una redelivery local solo recibe ACK |
| Después del ACK, antes de publicar | El emisor recupera la outbox y publica sin esperar otra entrada |
| Después de publicar, antes de registrar la confirmación | Se reintenta con el mismo id; el receptor deduplica |
| Después de `OUTPUT_CONFIRMED` | Esa salida no vuelve a publicarse |

Otra réplica puede procesar la misma entrada si el canal original pierde su
entrega. Los ids `b<n>:t`, `b<n>:b`, `b<n>:q1` no incluyen la réplica. Q1 usa esos
ids de extremo a extremo; las demás ramas deben incorporar su deduplicación.

## EOF y limpieza

El gateway identifica su EOF como `gateway_<id>:eof`. Recibirlo en la cola de
datos compromete el broadcast; recibirlo por control compromete el EOF propio.
Son fuentes distintas, por eso se deduplican con `(fuente, msg_id)`.

El EOF propio es una foto inmutable de los ids de entrada comprometidos y las
salidas comprometidas, incluso pendientes de enviar. Lleva `msg_id`,
`processed_ids` y `sent_ids`; los campos numéricos siguen presentes para los
receptores existentes. Un batch nuevo después de preparar esa foto produce su
salida y un `LATE_EOF`, aunque el EOF inicial todavía esté en la outbox. Datos y
controles se envían en el orden guardado.

El gateway espera los EOF de todas las réplicas, la cobertura de `b0` a
`b<N-1>` y todos los resultados Q1 anunciados. Usa uniones, no sumas de entregas.
Un batch sin resultados también cuenta como procesado. Repetir un EOF o
`LATE_EOF` no suma dos veces. Controles redundantes después de cerrar Q1 no la
reabren ni vuelven a emitir `QUERY_DONE`.

Después de completar exitosamente **las cinco consultas** y escribir `ALL_DONE`
al cliente, el gateway entrega `CLIENT_DONE` a un emisor que lo retiene en
memoria y reintenta cada destino hasta confirmarlo. Esta copia sobrevive a la
eliminación de la sesión, bajo el supuesto de que el gateway no cae. El cierre
del gateway termina también ese emisor; no hay recuperación del gateway.
Un error de entrega al cliente no produce `CLIENT_DONE`.

El clasificador compromete `CLIENT_DONE`, deja de aceptar trabajo nuevo de ese
cliente y espera a vaciar sus salidas. Después `finish()` agrega una marca a
`finished_clients.jsonl`, la sincroniza y elimina el archivo de trabajo. Una
caída entre la marca y el borrado deja una marca que gana sobre cualquier archivo
restante. Se retiene el id terminal para descartar entregas tardías; no se limita
a los últimos 1024. El EOF inicial nunca dispara esta limpieza.

## Colas de control durables por réplica

Los cuatro grupos usan nombres y routing keys coincidentes:

| Grupo | Cola de la réplica `i` |
|---|---|
| Clasificador | `control_clasificador.i` |
| Filtro de biografías | `control_filter_biography.i` |
| Descargador de imágenes | `control_image_downloader.i` |
| Procesador de texto | `control_text_processor.i` |

Cada nodo declara el exchange y **todas** las colas y bindings de su grupo antes
de consumir datos, con `durable=True`, `exclusive=False`, `auto_delete=False`.
El gateway también declara el grupo del clasificador. Una réplica que nunca
arrancó ya tiene dónde recibir controles. Reiniciar no purga ni elimina colas.
Los mensajes son persistentes, con publicación mandatory y publisher confirms.
Un publicador no inventa rutas al enviar: un destino no ligado sigue fallando.

`MessageMiddlewareExchangeRabbitMQ(..., queue_name=...)` exige un nombre para
consumir; el publicador puede omitirlo. Las colas anónimas de una ejecución vieja
no se migran. Hacer el cambio entre ejecuciones, sin clientes activos. No borrar
`.state` al reiniciar, y mantener ids y cantidad de réplicas de la ejecución.

La cola durable protege hasta el ACK. Solo el clasificador incorpora aquí el
commit durable anterior al ACK de control; los otros tres grupos todavía
necesitan persistir su aceptación y estado.

## Validación

Las pruebas unitarias cubren cortes de escritura, corrupción, finalización
interrumpida, ACK perdido, publicación sin confirmación registrada, replay sin
entradas, duplicados entre réplicas, broadcasts parciales, EOF con salidas
pendientes, backpressure y limpieza terminal. Se ejecutan con:

```sh
python3 -m unittest discover -s tests -t . -v
```

`tests.test_control_queues` requiere Pika (dependencia existente de los nodos).
La prueba con broker real usa una red Docker aislada y elimina sus contenedores
y colas temporales al terminar:

```sh
python3 -m tests.run_publisher_check
```

Verifica publicaciones tras inactividad, destinos sin binding, confirmaciones,
replicas que arrancan tarde, controles durante una caída y redelivery del ACK
pendiente al reconectar al mismo nombre de cola. También levanta el `main.py` del
clasificador como proceso, recupera salidas sin entradas nuevas, lo mata con
SIGKILL, lo reinicia con el mismo journal y verifica deduplicación, EOF y limpieza
con `CLIENT_DONE`.
