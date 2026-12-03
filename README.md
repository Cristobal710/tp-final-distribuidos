# Trabajo Práctico Final - Wikipedia

Sistema distribuido que analiza los artículos en inglés y francés del dataset [Wikipedia Structured Contents](https://www.kaggle.com/datasets/wikimedia-foundation/wikipedia-structured-contents) de Kaggle y responde 5 consultas.

## Ejecución

Cada nodo de caché verifica el volumen compartido `.state/q2_cache` al arrancar: reutiliza un directorio inicializado y prepara uno vacío automáticamente bajo un lock corto de inicialización, separado del lock del líder. Esto cubre `make up`, `make run`, `make run-subsets`, Docker Compose y reinicios, sin ejecutar `make init-cache` por separado. El montaje sigue siendo obligatorio; un marcador inválido o un directorio con datos sin marcador produce un error. Desplegar esta versión entre ejecuciones, con journals nuevos para el protocolo Q2 v2 y conservando el estado anterior.

`make up`: inicia los contenedores en segundo plano y termina. Para seguir los logs, usar `make logs`.

`make down`: detiene los contenedores y libera los recursos asociados.

`make clean`: detiene los contenedores y elimina por completo `.state` y `results`, incluidos los journals de recuperacion, la cache de imagenes y los resultados generados. Usar entre ejecuciones para empezar sin estado anterior, por ejemplo despues de cambiar la cantidad de replicas.

`make logs`: sigue los logs de todos los contenedores.

`make test`: corre los tests dentro de un contenedor.

`make test-reduced`: construye las imagenes, corre los tests y ejecuta todo el sistema con dos clientes de
15 articulos cada uno. Compara Q1–Q5 y verifica la integridad de las imagenes aceptadas de Q2.

`make test-q2-live`: ejecuta Q2 con los dos subsets y descargas HTTP reales; repite la entrada con la cache
cargada y exige los bytes de la instantanea de cache sin nuevos pedidos HTTP. Guarda los informes en `.artifacts/q2-live/`.

Para intentar 100 imágenes distintas con caché fría:
`make test-q2-live Q2_LIVE_ARGS="--images 100 --timeout 1800"`.
Toma las URLs de `expected/q2.csv.gz` y construye biografías sintéticas que recorren el pipeline Q2;
se puede elegir otro CSV con columnas `name,url,image_url` usando `--image-source ruta.csv`.
Son 100 candidatos en total entre los dos clientes. El test falla si falta alguna imagen y conserva
los estados HTTP, la primera respuesta 403 y la cantidad de respuestas HTTP 200 anteriores en `report.json`.
Ese contador mide respuestas HTTP, no descargas completas, y un 403 por sí solo no demuestra un límite de tasa.
La fase con caché caliente exige cero pedidos HTTP nuevos.

`make test-q2-recovery`: verifica recuperacion de Q2 con SIGKILL, procesos reales, RabbitMQ aislado y HTTP local.

`make test-text-recovery`: verifica el Text processor con RabbitMQ aislado, SIGKILL antes del ACK y de registrar una confirmacion de salida, y reentrega a otra replica.

`make test-full`: construye una particion real de 2 GB desde `~/Downloads/distr_dataset.zip`, ejecuta un solo
cliente contra todos los nodos y compara Q1–Q5 recibidas por TCP contra un calculo independiente.
Requiere Docker, Python 3 e Internet para las imagenes reales. Ver [detalle de la suite](tests/full_suite/README.md).

`make run`: borra los resultados anteriores de `client_0`, inicia los contenedores, sigue los logs del cliente y termina cuando el cliente termina (falla si el cliente sale con error).

`make run_local`: usa `datasets/distr_dataset.zip` directamente, sin descargar el dataset ni extraer archivos a disco. Usa todos los clientes de `nodes.env`, toma su `CLIENT_<n>_ROWS` por defecto y reemplaza su `CLIENT_<n>_DATA` por el ZIP para esta corrida, sin modificar `nodes.env`. Para reemplazar el límite de todos los clientes en esa corrida, usar `DATASET_ROWS_PER_PATTERN=200000 make run_local` (hasta 200.000 filas por idioma y cliente, 400.000 en total por cliente). El valor del host tiene prioridad sobre `CLIENT_<n>_ROWS`; `0` manda todo y un valor inválido detiene el comando antes de borrar resultados o iniciar contenedores.

Cada cliente lee primero los archivos ingleses y después los franceses en orden numérico, con las filas en su orden original. El límite se aplica por idioma: `1000` manda hasta 1000 filas inglesas y 1000 francesas; `0` manda todo. Todos los clientes leen el mismo dataset de forma independiente.

El comando valida que el ZIP se pueda abrir y contenga el primer archivo de ambos idiomas antes de borrar resultados o iniciar contenedores; luego borra los resultados de todos los clientes, construye/inicia el sistema, sigue sus logs y espera a que terminen todos. Falla si algún cliente sale con error. Las imágenes de Q2 se siguen descargando de Wikimedia cuando no están en caché.

Cada cliente escribe sus resultados en `results/<cliente>/`, un archivo JSONL por consulta (`q1.jsonl` … `q5.jsonl`).

Los puertos de RabbitMQ en el host se configuran con `RABBITMQ_HOST_PORT` (`5672` por defecto) y
`RABBITMQ_MANAGEMENT_HOST_PORT` (`15672` por defecto). Si el puerto `5672` ya esta ocupado, agrega
`RABBITMQ_HOST_PORT=5673` al archivo `.env` de la raiz y vuelve a ejecutar `make run-subsets`.
Los contenedores siguen conectandose a `rabbitmq:5672` dentro de la red de Docker.

### Cantidad de nodos

La cantidad de instancias de cada nodo se elige en `nodes.env`. `docker-compose.yaml` se genera a partir de ese archivo, así que no hay que editarlo a mano. `make up`, `make run`, `make run_local` y `make run-subsets` lo regeneran solos, y `make compose` lo regenera sin levantar nada. Al bajar una cantidad, las instancias que sobran se borran al levantar de nuevo. `IMAGE_CACHE_AMOUNT` configura las réplicas de caché (3 por defecto), independientemente de `IMAGE_DOWNLOADER_AMOUNT`. Bully elige un líder y los monitores vigilan ambos grupos. Sigue habiendo un solo gateway.

Los clientes también se eligen en `nodes.env`:

| Variable | Qué define |
|---|---|
| `CLIENT_AMOUNT` | Cantidad de clientes (`client_0`, `client_1`, ...) |
| `CLIENT_<n>_DATA` | De dónde saca los datos el cliente `n`: `kaggle` los baja del dataset de Wikimedia, y el nombre de una carpeta de `datasets/` (por ejemplo `client_0`) usa esos archivos locales |
| `CLIENT_<n>_ROWS` | Filas que manda el cliente `n`. Con `kaggle` o `make run_local` es el tope por idioma; con una carpeta local, el tope total. 0 manda todo |

Cada cliente de 0 a `CLIENT_AMOUNT - 1` tiene que tener su `DATA` y su `ROWS`. Por ejemplo, un cliente con 1000 filas por idioma de Kaggle y otro con el subset `client_1`:

```
CLIENT_AMOUNT=2
CLIENT_0_DATA=kaggle
CLIENT_0_ROWS=1000
CLIENT_1_DATA=client_1
CLIENT_1_ROWS=0
```

### Supervisión y apagado

Los siguientes valores del host o `.env` se aplican solamente a los monitores:

| Variable | Por defecto | Uso |
|---|---|---|
| `MONITOR_PING_INTERVAL_SECONDS` | `1` | Intervalo entre sondas UDP |
| `MONITOR_MISSED_PINGS` | `10` | Intervalos sin respuesta antes de sospechar una caída |
| `MONITOR_RESTART_GRACE_SECONDS` | `30` | Gracia inicial y después de observar la finalización de un reinicio |
| `MONITOR_MAX_CONCURRENT_RESTARTS` | `2` | Solicitudes Docker activas por monitor, sin cola de espera |

Compose inicia los monitores después de que todos sus trabajadores vigilados hayan arrancado (`service_started`), manteniendo la gracia de 30 segundos. Esto ordena el arranque de contenedores; no garantiza que la aplicación ya responda al heartbeat. Si Docker no puede arrancar un trabajador, Compose informa el error y no inicia los monitores dependientes. No hay dependencias entre monitores ni reinicios acoplados por Compose; los reinicios posteriores vía Docker mantienen la política del monitor.

El monitor procesa respuestas pendientes antes de evaluar vencimientos. Si su propio bucle se demora más que el umbral de fallo, vuelve a sondear y espera una ventana completa antes de reiniciar trabajadores. Un PONG no acorta la gracia de recuperación. Un timeout de Docker significa resultado desconocido: se mantiene la gracia y se siguen enviando sondas antes de reconsiderar el reinicio. El límite es por monitor y por solicitudes del cliente; una operación aceptada por Docker puede continuar después del timeout. Los tiempos de elección de las cachés no cambian.

`make down` detiene primero chaos monkey, luego los monitores (hasta 35 segundos para cerrar solicitudes Docker), y finalmente los trabajadores y RabbitMQ. Para aplicar estos cambios a una instalación existente, usar `make down` y luego `make up`; se conservan los volúmenes de estado.

`python3 -m tests.run_monitor_check` ejecuta un smoke aislado con la cantidad configurada de trabajadores (sólo heartbeat) y monitores reales: arranque, pausa del monitor, caída de un trabajador y apagado ordenado. `python3 -m tests.run_q2_freeze_check` verifica recuperación de una caché detenida con SIGSTOP y conservación del estado. Ambos usan nombres, red y estado propios; `--no-build` reutiliza las imágenes existentes. La prueba del pipeline completo con dos clientes de 15 artículos es `make test-reduced`.

### Visualización en vivo

Después de `make up`, ejecutar `make dashboard` desde otra terminal y abrir
<http://127.0.0.1:8787>. El dashboard corre en el host con Python 3, sin dependencias
Python adicionales, Prometheus, Grafana ni historial. La biblioteca del grafo está
incluida en el repositorio y no necesita Internet. Si las imágenes de los monitores
son anteriores a esta funcionalidad, `make up` las reconstruye y recrea.

El grafo muestra servicios, réplicas y colas, con conexiones dirigidas entre
productores, colas y consumidores, resultados al gateway y transferencias TCP de
imágenes. Inicialmente agrupa las réplicas; seleccionar un grupo lo expande. También
permite buscar, ajustar el zoom, mover nodos y filtrar las conexiones de datos,
control, supervisión y elección. El diseño compacto desplaza los grupos cercanos
al expandir réplicas y recupera el espacio con `Collapse group` en el inspector.
Las posiciones y el encuadre se conservan al actualizar; `Reset layout` deshace los
movimientos manuales. Los contadores grandes se abrevian en el grafo y se muestran
completos en el inspector. `make test-dashboard-layout` verifica el diseño con Node.js.

La visualización **no envía PING adicionales a trabajadores ni cachés**. Cada monitor
expone un `GET /status` interno en el puerto 9101 con una copia de las observaciones
que su bucle ya recibe. El dashboard consulta los monitores cada 2 segundos, Docker
cada 3 segundos y RabbitMQ cada 5 segundos. Un solo colector atiende a todas las
pestañas. El protocolo PING/PONG y las decisiones de elección y reinicio se mantienen.

Sólo un líder con observaciones recientes es fuente de estado de los trabajadores.
Durante elecciones, informes contradictorios o falta de observaciones, el dashboard
lo indica sin reutilizar estados verdes anteriores. La edad de la copia y del bucle
del monitor permiten detectar un bucle detenido aunque su servidor HTTP responda.
Los estados de recuperación, gracia de reinicio y reinicio pendiente se muestran
por separado. El gateway y los clientes muestran estado de contenedor, no una prueba
de respuesta de la aplicación; un cliente que sale con código 0 no se marca como una
caída. No se infiere el fin de una ejecución por tener las colas vacías.

Las colas muestran mensajes listos, sin ACK, totales y cantidad de consumidores.
Son mensajes RabbitMQ, que pueden contener batches de artículos. Una cola ausente
se distingue de una vacía. Ante errores de lectura, los valores anteriores quedan
marcados como desactualizados; no se reemplazan por ceros. Las flechas representan
rutas configuradas, no tráfico individual observado. El rol de las cachés no se
deduce de su heartbeat; las insignias de líder/seguidor corresponden a monitores.

Se requiere acceso al socket Docker y Docker Engine nativo en Linux con acceso
desde el host a las IP del bridge de los monitores. Docker Desktop, daemons remotos
y algunas instalaciones rootless no permiten ese acceso; se informa el error sin
sondear trabajadores como alternativa. El backend sólo lee la API de Docker y la
API de administración de RabbitMQ. No expone operaciones de reinicio, purga ni
consumo de mensajes. `Ctrl-C` cierra el dashboard sin detener el pipeline.

Configuración opcional en el entorno o `.env`:

| Variable | Por defecto | Uso |
|---|---|---|
| `DASHBOARD_PORT` | `8787` | Puerto HTTP del dashboard, ligado a `127.0.0.1` |
| `COMPOSE_PROJECT_NAME` | Nombre del directorio del repositorio | Proyecto cuyos contenedores se observan |
| `DASHBOARD_RABBITMQ_URL` | `http://127.0.0.1:<puerto management>` | API de administración; respeta `RABBITMQ_MANAGEMENT_HOST_PORT` |
| `DASHBOARD_RABBITMQ_USER` | `guest` | Usuario de la API de administración |
| `DASHBOARD_RABBITMQ_PASSWORD` | `guest` | Contraseña, usada solamente en el backend |
| `DASHBOARD_RABBITMQ_VHOST` | `/` | Virtual host de las colas |
| `MONITOR_STATUS_ENABLED` | `1` | Habilita el endpoint de cada monitor; `0` lo deshabilita |
| `MONITOR_STATUS_PORT` | `9101` | Puerto interno del endpoint, sin publicarlo en el host |

`make dashboard DASHBOARD_ARGS="--project otro-proyecto --port 8788"` permite elegir
otro proyecto o puerto. `python3 -m src.tools.live_dashboard --help` muestra las
opciones, incluyendo `--docker-socket` para un socket Unix alternativo.

### Validación de resultados

`make expected`: calcula las 5 consultas directamente sobre los mismos archivos y filas que manda el cliente, sin pasar por el sistema, y las escribe en `results/expected/` junto con sus hashes. En una corrida reducida también baja las imágenes de Q2 y guarda su sha256; con el dataset completo no, porque son más de 300 mil descargas. Usa `DATASET_ROWS_PER_PATTERN` del host, que tiene que coincidir con el `CLIENT_<n>_ROWS` del cliente a comparar en `nodes.env`. Por defecto es 0 (dataset completo) y se puede cambiar desde el host, por ejemplo con `export DATASET_ROWS_PER_PATTERN=20000` antes de `make expected`. Para comparar contra lo recién calculado: `make hashes EXPECTED=/results/expected`. Sin ese `EXPECTED`, una corrida reducida se compara contra el dataset completo y da `DIFIERE`.

`make pack-expected`: comprime `results/expected/` en `expected/`, que es la carpeta versionada con los resultados esperados del dataset completo.

`make compare`: compara `results/client_0/` contra `expected/` y dice, por consulta, si coincide o qué filas faltan y sobran (`make compare CLIENT=client_1` para otro cliente, `make compare EXPECTED=/results/expected` para comparar contra lo recién calculado sin comprimir). Q4 se compara en orden y Q2 por nombre y url, porque el sistema devuelve la imagen y lo esperado su url. En los subsets y en las corridas reducidas también se compara el sha256 de cada imagen, como `Imagenes Q2`.

`make hashes`: calcula un sha256 por consulta de `results/client_0/`, lo guarda en `results/client_0/hashes.txt` y lo muestra al lado del de `expected/hashes.txt`, diciendo si coincide.

`make expected-hashes`: regenera `expected/hashes.txt` a partir de `expected/`. Hace falta solo cuando cambian los esperados.

Los esperados son CSV y los resultados del cliente JSONL. Antes de comparar o calcular el hash, cada fila del cliente se pasa al formato del CSV: la fecha de Q1 de milisegundos a ISO en UTC y los números a texto. El hash de cada consulta es el sha256 de sus filas, sin encabezado, escritas como CSV y ordenadas (Q4 sin ordenar, porque el orden es parte de la respuesta).

### Subsets propios y varios clientes

`datasets/client_0` y `datasets/client_1` son dos subsets de 15 artículos elegidos a mano, uno por cliente, que cubren los casos de cada consulta (biografía con y sin imagen, antes y después de 2020, sin fecha, sin abstract, palabras compartidas entre idiomas). Cada uno tiene:

- `articles.txt`: la lista elegida, una línea por artículo con su archivo del dataset de Kaggle y su url.
- `articles.parquet`: los artículos tal cual vienen en Kaggle, que es lo que manda el cliente.
- `articles.json`: los mismos artículos en texto, para leerlos.
- `expected/`: el resultado esperado de cada consulta y sus hashes. `q2_images.csv` tiene el sha256 de cada imagen de Q2, bajada de Wikimedia sin pasar por el sistema.

`make subsets`: arma `articles.parquet`, `articles.json` y `expected/` de cada subset a partir de su `articles.txt`. Hace falta solo cuando cambia la lista.

`make run-subsets`: corre el sistema con `client_0` y `client_1` mandando cada uno su subset al mismo tiempo (`docker-compose.subsets.yaml`), y termina cuando terminan los dos.

`make hashes-subsets`: compara los hashes de `results/client_0/` contra `datasets/client_0/expected/` y los de `results/client_1/` contra `datasets/client_1/expected/`.

Para ver el detalle de un cliente: la entrada en `datasets/client_0/articles.json`, lo esperado en `datasets/client_0/expected/` y lo obtenido en `results/client_0/`. `make compare CLIENT=client_1 EXPECTED=/datasets/client_1/expected` muestra qué filas faltan o sobran.

Reglas que usa el cálculo directo: el período sale de `date_created` (sin fecha, el artículo no entra en Q1, Q2 ni Q5); las palabras son `\b\w+\b` en minúsculas, sin números ni stopwords de NLTK en inglés y francés, contadas una vez por abstract; Q5 compara la cantidad de palabras de cada abstract desde 2021 contra el promedio de los abstracts hasta 2020.

## Estructura

```
src/
  client/                 cliente
    main.py               configuracion, SIGTERM y arranque
    sender.py             arma los batches y los manda al gateway
    receiver.py           recibe Q1–Q5 mientras se envia la entrada y guarda resultados e imagenes
    dataset/
      kaggle.py           baja los archivos de Kaggle en un hilo aparte
      reader.py           lee las filas de cada archivo Parquet
      local.py            recorre una particion local sin modificar sus archivos
    Dockerfile
    requirements.txt
  gateway/                gateway
    main.py               configuracion, SIGTERM y arranque
    server.py             acepta clientes, se queda con las columnas necesarias y publica en clasificacion
    results.py            consume resultados, coordina los EOF por consulta y responde por el socket del cliente
    Dockerfile
    requirements.txt
  nodes/                  nodos de procesamiento
    classifier/
      main.py             configuracion, SIGTERM y arranque
      classifier.py       calcula periodo e idioma y reparte en texto, bio y resultados (Q1)
      Dockerfile
      requirements.txt
    filter_biography/
      main.py             configuracion, SIGTERM y arranque
      filter_biography.py  filtra las bios por biography o biographie y publica pedidos de imagenes
      Dockerfile
      requirements.txt
    image_downloader/
      main.py             configuracion, SIGTERM y arranque
      image_downloader.py descarga en un hilo aparte y publica cada resultado de Q2
      download.py         un intento HTTP a disco con buffers acotados
      cache_client.py     GET/SET y receptor TCP de imágenes
      Dockerfile
      requirements.txt
    image_cache/
      main.py             inicialización, Bully y heartbeat
      cache_state.py      lock del volumen, blobs y journal compartido
      cache_service.py    consumidor GET/SET/END y transferencias TCP
      Dockerfile
      requirements.txt
    text_processor/
      main.py             configuracion, SIGTERM y arranque
      text_processor.py   consume texto, coordina los EOF de los clasificadores con los otros Text processor y da cada texto a las salidas
      words.py            saca las palabras de un abstract (minusculas, sin stopwords ni numeros)
      words_output.py     salida de Q3 y Q4: cuenta palabras por batch y las manda al contador que le toca por hash
      q5_output.py        salida de Q5: cuenta palabras distintas y separa estadisticas historicas y candidatos
      Dockerfile
      requirements.txt
    word_counter/
      main.py             configuracion, SIGTERM y arranque
      word_counter.py     guarda las palabras de su shard y, al terminar un cliente, manda las compartidas (Q3) y su top (Q4)
      word_buckets.py     los archivos donde guarda las palabras de un cliente, uno por bucket de hash, y su lectura de a uno
      shard_summary.py    suma lo contado de cada archivo y arma las palabras compartidas y el top local
      Dockerfile
      requirements.txt
    join_q3/
      main.py             configuracion, SIGTERM y arranque
      join_q3.py          junta las palabras compartidas de todos los contadores y publica Q3
      Dockerfile
      requirements.txt
    top20/
      main.py             configuracion, SIGTERM y arranque
      top20.py            junta los tops locales y publica el top 20 de Q4
      Dockerfile
      requirements.txt
    average/
      main.py             configuracion, SIGTERM y arranque
      average.py          acumula las estadisticas por cliente y publica el promedio final exacto
      Dockerfile
      requirements.txt
    comparator/
      main.py             configuracion, SIGTERM y arranque
      comparator.py       guarda candidatos en disco y publica los que superan el promedio de Q5
      Dockerfile
      requirements.txt
  q3q4/                   lo que comparten solo los nodos de Q3 y Q4 (word_counter, join_q3 y top20); lo copian sus Dockerfiles
    stage.py              recorrido de un mensaje: lo que llega de la etapa anterior, sus EOF y el cierre de cada cliente
    bootstrap.py          arranque comun: log, heartbeat, publicadores y SIGTERM
    row_sender.py         manda filas partidas en mensajes y cierra con el EOF que cuenta lo enviado
    results_publisher.py  manda resultados de una consulta al gateway de cada cliente
    ranking.py            la regla de orden del top de Q4 (mas articulos y, si empatan, orden alfabetico)
  common/                 lo que comparten todos los nodos
    batching/
      batch_builder.py    junta items en batches con tope de cantidad y de bytes
    eof/
      upstream_tracker.py cuenta los EOF de la etapa anterior para saber cuando termino un cliente
    middleware/
      middleware.py       interfaz del middleware
      middleware_rabbitmq.py  implementacion con RabbitMQ
    partition/
      partition.py        hashes estables para repartir claves entre instancias y entre archivos de una instancia
    protocol/
      external.py         mensajes entre cliente y gateway y serializacion
      internal.py         mensajes entre nodos
      articles.py         formato de los batches de articulos
    publisher/
      reconnecting_publisher.py  publicador con conexion persistente y heartbeats atendidos por su hilo propietario
    safe_socket/
      safe_socket.py      lectura y escritura completas sobre sockets
    storage/
      client_files.py     un archivo por cliente para guardar filas hasta que termina
  rabbitmq/
    Dockerfile
  tools/
    expected/
      expected.py         calcula los resultados esperados de cada consulta directo sobre el dataset
      compare.py          compara los resultados de un cliente contra los esperados
      hashes.py           calcula un hash por consulta y lo compara contra los hashes esperados
      subset.py           arma un subset con los articulos elegidos a mano
      images.py           baja las imagenes de Q2 de un subset y guarda su sha256
      Dockerfile
      requirements.txt
    compose/
      generate_compose.py  genera docker-compose.yaml a partir de nodes.env
datasets/                 subsets propios elegidos a mano, uno por cliente
expected/                 resultados esperados del dataset completo
tests/                    tests
nodes.env                 cantidad de instancias de cada nodo y clientes con su origen de datos y filas
docker-compose.yaml       generado a partir de nodes.env
docker-compose.subsets.yaml  agrega client_1 y hace que cada cliente mande su subset
```

## Variables de entorno

### Cliente

| Variable | Descripción | Por defecto |
|---|---|---|
| `SERVER_HOST` | Host del gateway | |
| `SERVER_PORT` | Puerto del gateway | `5678` |
| `KAGGLE_DATASET` | Dataset de Kaggle | `wikimedia-foundation/wikipedia-structured-contents` |
| `DATASET_FILE_PATTERNS` | Archivos a bajar, separados por coma. `{:05}` es el número de archivo | inglés y francés |
| `DATASET_FILES_PER_PATTERN` | Archivos de cada patrón. 0 baja todos | `0` |
| `DATASET_ROWS_PER_PATTERN` | Máximo de filas a mandar de cada patrón (idioma). 0 manda todas. En `make run_local`, un valor explícito del host reemplaza `CLIENT_<n>_ROWS` para todos los clientes | `0` |
| `CLIENT_COLUMNS` | Columnas a mandar, separadas por coma. Vacía manda todas | las 8 que usan las consultas |
| `PARQUET_ROWS_PER_READ` | Filas por bloque al leer cada archivo | `2048` |
| `MAX_BATCH_ROWS` | Máximo de filas por batch | `200` |
| `MAX_BATCH_BYTES` | Máximo de bytes por batch | `1048576` |
| `CONNECT_ATTEMPTS` | Intentos de conexión con el gateway | `10` |
| `CONNECT_RETRY_SECONDS` | Espera entre intentos de conexión | `1` |
| `DOWNLOAD_DIR` | Directorio de las descargas | `/tmp/downloads` |
| `DOWNLOAD_FILES_AHEAD` | Archivos que se bajan por adelantado | `1` |
| `DOWNLOAD_POLL_SECONDS` | Espera entre intentos de dejar un archivo listo | `0.5` |
| `DOWNLOAD_STOP_TIMEOUT_SECONDS` | Espera máxima al hilo de descarga al terminar | `5` |
| `LOCAL_DATASET_DIR` | Directorio Parquet local; si se indica, se usa en lugar de Kaggle | vacío |
| `LOCAL_DATASET_ZIP` | ZIP local; tiene prioridad sobre Kaggle y `LOCAL_DATASET_DIR`, y conserva el tope por idioma. Lo configura `make run_local` | vacío |
| `RESULT_DIR` | Directorio de q1–q5.jsonl, imagenes y summary.json | `/tmp/results` |
| `RESULT_TIMEOUT_SECONDS` | Espera máxima de resultados despues de enviar toda la entrada | `7200` |

### Gateway

| Variable | Descripción | Por defecto |
|---|---|---|
| `SERVER_HOST` | Dirección donde escucha | `0.0.0.0` |
| `SERVER_PORT` | Puerto donde escucha | `5678` |
| `GATEWAY_ID` | Identificador del gateway | `0` |
| `RABBITMQ_HOST` | Host de RabbitMQ | `rabbitmq` |
| `CLASSIFICATION_QUEUE` | Cola donde publica los artículos | `clasificacion` |
| `RESULTS_QUEUE_PREFIX` | Cola consumida: prefijo seguido de `.<GATEWAY_ID>` | `resultados` |
| `CLASSIFIER_AMOUNT` | Origenes de entrada para Q1 y Q2 | `1` |
| `Q2_SPOOL_DIR` | Staging a disco de imágenes y salidas pendientes | `/data/q2_spool` |
| `GATEWAY_MAX_IMAGE_SENDERS` | Emisores concurrentes al cliente | `2` |
| `COMPARATOR_AMOUNT` | Origenes esperados para Q5 | `1` |

### Clasificador

| Variable | Descripción | Por defecto |
|---|---|---|
| `CLASSIFIER_ID` | Identificador del clasificador | `0` |
| `CLASSIFIER_AMOUNT` | Cantidad de clasificadores | `1` |
| `RABBITMQ_HOST` | Host de RabbitMQ | `rabbitmq` |
| `CLASSIFICATION_QUEUE` | Cola de la que consume | `clasificacion` |
| `CONTROL_EXCHANGE` | Exchange por el que se avisan los EOF entre clasificadores | `control_clasificador` |
| `TEXT_QUEUE` | Cola de los textos (Q3, Q4 y Q5) | `texto` |
| `BIO_QUEUE` | Cola de los artículos hasta 2020 (Q2) | `bio` |
| `RESULTS_QUEUE_PREFIX` | Prefijo de las colas de resultados, a las que se les agrega `.<gateway_id>` | `resultados` |

Los publicadores arrancan su hilo propietario y abren la conexion al primer envio. Ese hilo realiza todas las
operaciones de Pika y atiende sus eventos cada 100 ms mientras no hay envios, conservando la conexion entre
batches. Las conexiones se cierran ante fallos o al llamar a `close()`, que espera el envio activo y termina
el hilo; un envio posterior puede abrir otro. Un fallo detectado en reposo se limpia y la siguiente
publicacion abre una conexion nueva. Cada publicador usado agrega un hilo y, mientras esta conectado, una
conexion; los publicadores que nunca se usan no crean ninguno. RabbitMQ confirma cada
publicacion y el enrutamiento es obligatorio. Un fallo de confirmacion o enrutamiento se propaga sin reintentar
automaticamente el mensaje: un broadcast parcial podria haber entregado algunos EOF. `make test-publisher`
verifica este comportamiento contra un broker real, incluyendo heartbeats durante inactividad y recuperacion
tras detener el broker. Los logs del cliente y del broker, incluso en pruebas exitosas, quedan en
`.artifacts/publisher/`. Se mantienen los timeouts de conexion, socket y bloqueo del middleware; una espera
interrumpida no autoriza repetir un envio que podria haberse confirmado. Este mecanismo atiende los
heartbeats de publicadores; los callbacks largos de consumidores requieren su propio tratamiento.

### Filter biography

| Variable | Descripción | Por defecto |
|---|---|---|
| `FILTER_BIOGRAPHY_ID` | Identificador del filtro | `0` |
| `FILTER_BIOGRAPHY_AMOUNT` | Cantidad de filtros | `1` |
| `RABBITMQ_HOST` | Host de RabbitMQ | `rabbitmq` |
| `BIO_QUEUE` | Cola de candidatos de Q2 | `bio` |
| `IMAGES_QUEUE` | Cola compartida de pedidos de imagen | `imagenes` |
| `CONTROL_EXCHANGE` | Cola de control heredada; no recibe nuevos CLIENT_DONE del gateway | `control_filter_biography` |
| `RESULTS_QUEUE_PREFIX` | Manifiestos y controles por gateway | `resultados` |
| `DATA_DIR` | Journal privado del filtro | `/data` |
| `OUTBOX_MAX_PENDING_BYTES` | Limite blando de salidas pendientes mas una transaccion | `67108864` |
| `MAX_BATCH_ROWS` | Maximo de pedidos por mensaje | `200` |
| `MAX_BATCH_BYTES` | Maximo de bytes del mensaje completo | `1048576` |

### Image downloader y caché Q2

| Variable | Descripción | Por defecto |
|---|---|---|
| `IMAGE_DOWNLOADER_ID` / `IMAGE_DOWNLOADER_AMOUNT` | Identidad y cantidad de descargadores | `0` / `1` |
| `RABBITMQ_HOST` | Broker de mensajes durables | `rabbitmq` |
| `IMAGES_QUEUE` | Pedidos de imagen | `imagenes` |
| `CONTROL_EXCHANGE` | Respuestas GET/SET por réplica | `control_image_downloader` |
| `DATA_DIR` | Journal privado y archivos de salida del descargador | `/data` |
| `MAX_PENDING_BATCHES` | Pedidos aceptados sin resolver | `2` |
| `Q2_CACHE_REQUEST_QUEUE` | GET/SET y copias del marcador END | `q2_cache_requests` |
| `Q2_RESULT_MARKER_EXCHANGE` | Exchange directo para END | `q2_result_markers` |
| `RESULTS_QUEUE_PREFIX` | Prefijo de cola por gateway | `resultados` |
| `HTTP_CONNECT_TIMEOUT_SECONDS` | Timeout de conexión HTTP | `10` |
| `HTTP_READ_IDLE_TIMEOUT_SECONDS` | Timeout de inactividad de lectura HTTP | `30` |
| `DOWNLOAD_INTERVAL_SECONDS` | Separación mínima entre inicios HTTP por réplica | `0` |
| `CACHE_RPC_TIMEOUT_SECONDS` | Espera de RPC sin transferencia activa | `5` |
| `IMAGE_TRANSFER_PORT` / `IMAGE_TRANSFER_IDLE_SECONDS` | TCP del descargador y timeout de inactividad | `9100` / `30` |
| `IMAGE_CHUNK_BYTES` | Buffer/mensaje de datos; no limita el archivo completo | `65536` |
| `IMAGE_CACHE_ID` / `IMAGE_CACHE_AMOUNT` | Identidad y cantidad de réplicas de caché | `0` / `1` |
| `CACHE_DATA_DIR` | Volumen compartido exclusivo de las cachés | `/data/cache` |
| `CACHE_REQUIRE_MOUNT` | Rechazar una ruta que no sea el montaje esperado | `1` |
| `CACHE_ELECTION_PORT` | Puerto de Bully, separado del heartbeat 9000 | `9001` |
| `CACHE_MAX_TRANSFERS` / `CACHE_MAX_PENDING_COMMANDS` | Transferencias y trabajo admitido acotados | `2` / `64` |

La política Wikimedia es fija: cinco intentos totales y esperas de 15, 30, 45 y 60 segundos. Los reintentos de caché, TCP y publicación no consumen ese presupuesto. No hay límite de tamaño total de imagen; las cotas se aplican a buffers, metadatos y concurrencia.

### Text processor

| Variable | Descripción | Por defecto |
|---|---|---|
| `TEXT_PROCESSOR_ID` | Identificador del Text processor | `0` |
| `TEXT_PROCESSOR_AMOUNT` | Cantidad de Text processor | `1` |
| `CLASSIFIER_AMOUNT` | Cantidad de clasificadores, que es cuantos EOF espera | `1` |
| `WORD_COUNTER_AMOUNT` | Cantidad de contadores de palabras (shards) | `1` |
| `AVERAGE_AMOUNT` | Cantidad de nodos Average de Q5 | `1` |
| `COMPARATOR_AMOUNT` | Cantidad de comparadores de Q5 | `1` |
| `RABBITMQ_HOST` | Host de RabbitMQ | `rabbitmq` |
| `TEXT_QUEUE` | Cola de la que consume | `texto` |
| `CONTROL_EXCHANGE` | Exchange por el que se reenvian los EOF de los clasificadores entre Text processor | `control_text_processor` |
| `WORDS_QUEUE_PREFIX` | Prefijo de las colas de los contadores, a las que se les agrega `.<shard>` | `palabras` |
| `AVERAGE_QUEUE_PREFIX` | Prefijo de las colas de estadisticas de Q5 por hash del cliente | `promedio` |
| `COMPARISON_QUEUE_PREFIX` | Prefijo de las colas de candidatos de Q5 por comparador | `comparacion` |
| `DATA_DIR` | Directorio del journal privado de la replica | `/data` |
| `OUTBOX_MAX_PENDING_BYTES` | Umbral de bytes pendientes antes de pausar datos | `67108864` |
| `MAX_BATCH_ROWS` | Máximo de filas por mensaje de palabras | `2000` |
| `MAX_BATCH_BYTES` | Máximo de bytes por mensaje de palabras | `1048576` |

### Contador de palabras

| Variable | Descripción | Por defecto |
|---|---|---|
| `WORD_COUNTER_ID` | Identificador del shard | `0` |
| `TEXT_PROCESSOR_AMOUNT` | Cantidad de Text processor, que es cuantos EOF espera | `1` |
| `JOIN_Q3_AMOUNT` | Cantidad de Join Q3 | `1` |
| `TOP20_AMOUNT` | Cantidad de Top 20 final | `1` |
| `RABBITMQ_HOST` | Host de RabbitMQ | `rabbitmq` |
| `WORDS_QUEUE_PREFIX` | Prefijo de su cola, a la que se le agrega `.<WORD_COUNTER_ID>` | `palabras` |
| `JOIN_Q3_QUEUE_PREFIX` | Prefijo de las colas del Join Q3 | `join_q3` |
| `TOP20_QUEUE_PREFIX` | Prefijo de las colas del Top 20 final | `top20` |
| `DATA_DIR` | Directorio donde guarda los archivos de cada cliente | `/data` |
| `WORD_COUNTER_BUCKETS` | Archivos por cliente entre los que reparte las palabras. Al terminar procesa uno a la vez, así que más archivos es menos memoria | `16` |
| `TOP_SIZE` | Cantidad de palabras de su top local | `20` |
| `MAX_BATCH_ROWS` | Máximo de filas por mensaje | `2000` |
| `MAX_BATCH_BYTES` | Máximo de bytes por mensaje | `1048576` |

### Join Q3

| Variable | Descripción | Por defecto |
|---|---|---|
| `JOIN_Q3_ID` | Identificador del Join Q3 | `0` |
| `WORD_COUNTER_AMOUNT` | Cantidad de contadores, que es cuantos EOF espera | `1` |
| `RABBITMQ_HOST` | Host de RabbitMQ | `rabbitmq` |
| `JOIN_Q3_QUEUE_PREFIX` | Prefijo de su cola, a la que se le agrega `.<JOIN_Q3_ID>` | `join_q3` |
| `RESULTS_QUEUE_PREFIX` | Prefijo de las colas de resultados | `resultados` |
| `DATA_DIR` | Directorio donde guarda un archivo por cliente | `/data` |
| `MAX_BATCH_ROWS` | Máximo de filas por mensaje de resultados | `2000` |
| `MAX_BATCH_BYTES` | Máximo de bytes por mensaje de resultados | `1048576` |

### Top 20 final

| Variable | Descripción | Por defecto |
|---|---|---|
| `TOP20_ID` | Identificador del Top 20 final | `0` |
| `WORD_COUNTER_AMOUNT` | Cantidad de contadores, que es cuantos EOF espera | `1` |
| `RABBITMQ_HOST` | Host de RabbitMQ | `rabbitmq` |
| `TOP20_QUEUE_PREFIX` | Prefijo de su cola, a la que se le agrega `.<TOP20_ID>` | `top20` |
| `RESULTS_QUEUE_PREFIX` | Prefijo de las colas de resultados | `resultados` |
| `TOP_SIZE` | Cantidad de palabras del resultado de Q4 | `20` |

### Average (Q5)

| Variable | Descripción | Por defecto |
|---|---|---|
| `AVERAGE_ID` | Identificador del shard | `0` |
| `AVERAGE_AMOUNT` | Cantidad de nodos Average | `1` |
| `TEXT_PROCESSOR_AMOUNT` | Cantidad de Text processors cuyos EOF espera | `1` |
| `COMPARATOR_AMOUNT` | Cantidad de comparadores que reciben el promedio final | `1` |
| `RABBITMQ_HOST` | Host de RabbitMQ | `rabbitmq` |
| `AVERAGE_QUEUE_PREFIX` | Prefijo de su cola de estadisticas | `promedio` |
| `FINAL_AVERAGE_QUEUE_PREFIX` | Prefijo de las colas durables por comparador para el promedio final | `promedio_final` |

### Comparator (Q5)

| Variable | Descripción | Por defecto |
|---|---|---|
| `COMPARATOR_ID` | Identificador del comparador | `0` |
| `COMPARATOR_AMOUNT` | Cantidad de comparadores | `1` |
| `TEXT_PROCESSOR_AMOUNT` | Cantidad de Text processors cuyos EOF espera | `1` |
| `RABBITMQ_HOST` | Host de RabbitMQ | `rabbitmq` |
| `COMPARISON_QUEUE_PREFIX` | Prefijo de su cola de candidatos | `comparacion` |
| `FINAL_AVERAGE_QUEUE_PREFIX` | Prefijo de su cola durable de promedios finales | `promedio_final` |
| `RESULTS_QUEUE_PREFIX` | Prefijo de las colas de resultados por gateway | `resultados` |
| `DATA_DIR` | Directorio de los archivos de candidatos pendientes | `/data` |
| `MAX_BATCH_ROWS` | Maximo de filas por resultado | `2000` |
| `MAX_BATCH_BYTES` | Maximo de bytes del mensaje completo de resultados | `1048576` |
| `DRAIN_BATCH_ROWS` | Maximo de candidatos leidos por paso al recorrer un archivo | `1000` |

## Q2

El clasificador y el filtro conservan los IDs por posición, manifiestos y cobertura de entrada. El descargador registra cada pedido antes del ACK y consulta la caché para asignar un propietario estable al trabajo `(client_id, job_id)`. Repetir una URL en otro trabajo sigue generando su resultado correspondiente.

Las réplicas `image_cache_N` comparten `.state/q2_cache`. Bully elige el líder, que adquiere un `flock` antes de recuperar o escribir el journal. Solo él consume `q2_cache_requests`. GET/SET transporta metadatos por RabbitMQ; en un HIT el líder abre TCP y envía el archivo al descargador. En SET abre TCP y lo recibe. Ambos caminos usan una cabecera acotada seguida de bytes crudos, con tamaño y SHA-256 conocidos. Un SET incompleto se reintenta desde el archivo/journal privado del descargador; `SET_OK` se envía después del commit durable.

Wikimedia se descarga a disco, como máximo cinco veces por trabajo, con cuatro esperas de 15/30/45/60 segundos. El contador sobrevive reinicios. Un fallo de caché o RabbitMQ no genera SKIP ni repite HTTP cuando ya existe el archivo. Los fallos permanentes de origen pueden generar SKIP antes; el quinto fallo transitorio agota el presupuesto. Los errores de disco son fallos de infraestructura.

El resultado seleccionado queda inmutable en el journal privado. El descargador publica BEGIN y CHUNKs binarios persistentes en `resultados.<gateway_id>`. Tras confirmar todo el cuerpo publica END una vez en `q2_result_markers`, con bindings a esa cola y a `q2_cache_requests`. La caché registra BODY_PUBLISHED antes del ACK de su copia. Al recuperar, esa prueba permite reenviar solo END. La publicación final requiere su confirmación y un SET en la caché. Ninguno de esos estados afirma que el cliente ya recibió la imagen.

El gateway ensambla y valida el archivo en disco, deduplica por trabajo y transmite al cliente un Q2_IMAGE pequeño seguido de exactamente los bytes del archivo, bajo el lock de su sesión. El cliente verifica el hash y guarda `images/<sha256>.png`, sin transcodificar. Q2 conserva sus condiciones de fin por cobertura, manifiestos y una decisión por posición.

El gateway no consulta trabajadores ni emite estado, recibos o CLIENT_DONE internos. Los archivos privados se liberan después de la publicación final; los metadatos de deduplicación se retienen. La limpieza por cliente se difiere. El modelo mantiene gateway, broker y cliente vivos, discos de trabajadores preservados y volumen de caché compartido disponible.

Ver [recuperación de Q2](docs/recuperacion_q2.md) para orden de persistencia, fallos, operación y pruebas.

## Q3 y Q4

Q3 y Q4 comparten el Text processor con Q5. El Text processor saca las palabras de cada abstract una sola vez (igual que el notebook de referencia: minusculas, `\b\w+\b`, sin las stopwords de NLTK en ingles y frances ni numeros) y se las da a la salida de cada consulta. Cada salida implementa:

- `prepare_batch(client_id, gateway_id, texts, msg_id)`: recibe los `ProcessedText` y devuelve sobres `{destination, msg_id, body}` sin publicar. Los ids y destinos dependen del batch de entrada.
- `prepare_eofs(client_id, sent, encode)`: prepara controles para todos sus destinos, incluyendo los vacios. Cada destino tiene un id de control propio.
- `publisher(destination)` y `close()`: permiten al emisor usar y cerrar los publicadores existentes.

El Text processor guarda en un solo `INPUT_COMMITTED` la identidad de entrada, el cambio de estado y los cuerpos completos de salida, antes del ACK. Datos y controles usan el mismo journal y un lock; cada consumidor confirma en su propio hilo. La outbox publica despues, espera publisher confirm y guarda `OUTPUT_CONFIRMED` antes de retirar la salida. Un envio incierto se repite con los mismos bytes e id. La recuperacion termina antes de abrir consumidores y el emisor retoma salidas aunque no haya entradas nuevas.

Cada replica monta `.state/text_processor_<id>:/data`. La capacidad de la outbox pausa datos sin bloquear el loop del broker. El EOF local conserva una foto inmutable; un batch nuevo posterior compromete sus salidas y `LATE_EOF` juntos. Los journals y metadatos de deduplicacion se retienen: el gateway actual no emite `CLIENT_DONE`, y un EOF local o una outbox vacia no prueban que la cola compartida ya no entregara trabajo.

Se mantienen los supuestos de gateway y broker vivos, identidad y disco preservados, y topologia, limites de batching y stopwords fijos durante la ejecucion. Desplegar entre ejecuciones con journals nuevos para Text processor, WordCounter, Average y Comparator; conservar aparte los anteriores, cuyos controles numericos no tienen las identidades necesarias para este protocolo.

La salida de Q3 y Q4 es `WordsOutput`. Q5 usa `Q5Output`, registrada junto a ella en `text_processor/main.py`. Los tipos de mensaje 7 a 9 de `internal.py` son de Q3 y Q4; los tipos 11 a 13 son de Q5.

Cada palabra va al contador `shard_of(palabra, WORD_COUNTER_AMOUNT)`. El contador guarda en disco lo que le llega de cada cliente, repartido en `WORD_COUNTER_BUCKETS` archivos según `bucket_of(palabra, WORD_COUNTER_BUCKETS)`, así todas las apariciones de una palabra quedan en el mismo archivo. Cuando terminan los datos, procesa los archivos de a uno (en memoria hay un solo archivo a la vez) y manda las palabras que aparecen en artículos en inglés y en francés al Join Q3 y sus `TOP_SIZE` palabras con más artículos al Top 20 final, ambos elegidos por `shard_of(client_id, cantidad)`. El Join Q3 publica las palabras en `resultados.<gateway_id>` como Q3, y el Top 20 final publica las 20 primeras, con empate por orden alfabetico, como Q4.

### EOF

Cada EOF conserva `processed`, `total` y `sent` e incluye `msg_id`, `processed_ids` y `sent_ids` en la entrada del Text processor y sus consumidores directos. `common/eof/IdTracker` combina uniones de ids; repetir un EOF, un `LATE_EOF` o un batch en otra replica no aumenta las cuentas.

- El Text processor reenvia cada control del clasificador a las colas durables del grupo mediante la outbox. Espera todos los clasificadores y cobertura de los batches `b0` a `b<N-1>`. La union de sus `sent_ids` determina cuantos batches de texto existen, incluso si algunos batches de articulos no produjeron texto.
- WordCounter, Average y Comparator esperan todos los Text processor, cobertura del total de textos unicos y recepcion exacta de la union de salidas anunciadas para su destino. Los controles y sus identidades se conservan en sus journals.
- Join Q3 y Top 20 mantienen `UpstreamTracker` y sus cuentas existentes, con entradas deduplicadas por id.

## Q5

Q5 devuelve `[url, word_count]` de los articulos creados desde 2021 cuyo abstract tiene mas palabras distintas
que el promedio de los articulos creados hasta 2020 del mismo cliente. Ambas ramas usan `len(set(text.words))`,
despues de la limpieza compartida del Text processor. Las fechas desconocidas se ignoran; un abstract vacio
cuenta como cero palabras y, si es historico, igual suma un articulo al denominador. El promedio incluye los idiomas de entrada juntos.

`Q5Output` publica un `PartialAverage(total_words, article_count)` por batch con articulos historicos en
`promedio.<shard_of(client_id, AVERAGE_AMOUNT)>`. Los candidatos `CandidateArticle(url, word_count)` van en batches
por `shard_of(msg_id, COMPARATOR_AMOUNT)` a `comparacion.<id>`. Los limites de Q5 incluyen el mensaje JSON completo; una fila individual
demasiado grande se descarta con un aviso. Las estadisticas no se descartan: un limite insuficiente detiene el procesamiento.

Cada Text processor manda EOF (y LATE_EOF cuando corresponde) al Average del cliente y a todos los comparadores,
incluyendo destinos con cero mensajes. Average espera todos los origenes, la cobertura de textos unicos y
todos los ids de salida anunciados para su destino. Acumula sumas y cantidades, conserva el promedio exacto como
`FinalAverage(total_words, article_count)` y manda una copia a cada cola durable `promedio_final.<comparador>`.
Este broadcast usa colas propias por comparador, de manera que el promedio tambien queda disponible antes de que arranque su consumidor.

Comparator guarda candidatos en un archivo por cliente hasta conocer su promedio. Tiene un hilo para recibir promedios,
que programa su manejo en el hilo del consumidor de candidatos. Solo ese ultimo hilo toca el estado, los archivos y las salidas.
El archivo se recorre en pasos acotados por cantidad de candidatos y bytes, incluso cuando ninguno coincide,
para seguir atendiendo RabbitMQ. Los candidatos nuevos se comparan directamente mientras se vacia el archivo anterior.
La comparacion exacta es `word_count * article_count > total_words`, siempre que article_count sea positivo.
Sin articulos historicos no hay resultados; un promedio cero con articulos historicos permite los conteos positivos.

Los candidatos, promedios y controles se comprometen antes del ACK. Los resultados preparados se guardan en la outbox y se retoman al reiniciar; los datos y controles repetidos no vuelven a contar. Average y Comparator conservan marcas durables de clientes terminados y liberan sus datos cuando sus salidas estan confirmadas.

Cada Comparator manda su EOF con `query=5` cuando tiene el promedio final, termino de vaciar el archivo y completo los
EOF y conteos de todos los Text processors. En ese EOF, processed y total son cantidades locales de batches de candidatos;
sent es la cantidad de mensajes de resultados publicados por esa instancia. El consumidor del gateway espera
todos los comparadores y verificar los resultados recibidos contra la suma de sent, sin tratar el total local de un comparador
como un total global (`UpstreamTracker(..., check_total=False, check_received=True)`).

La cantidad de Average y de Comparator se elige en `nodes.env`.
Los resultados se publican en `resultados.<gateway_id>` y el gateway los reenvia al cliente.

Los tests `test_q5_output.py`, `test_average.py`, `test_comparator.py` y `test_q5_pipeline.py` cubren los componentes y
la comparacion contra un calculo directo, con varios clientes, replicas, ordenes de llegada y batches tardios.
`make test` ejecuta estos tests junto al resto del repositorio.

## Entrega de resultados

El cliente recibe en un hilo mientras otro envia articulos. El gateway mantiene la conexion despues de `END_OF_DATA`,
publica el EOF de entrada y espera los cinco finales. Un consumidor de resultados por gateway enruta por client_id.
Q1 verifica identidades de batches y Q2 cobertura de clasificadores, manifiestos y decisiones; Q3 y Q4 esperan el unico nodo final del cliente;
Q5 espera todos los comparadores y sus cantidades locales de sent.

El protocolo externo conserva ARTICLES=1 y END_OF_DATA=2 y agrega RESULTS=3 (`{query, rows}`),
QUERY_DONE=4 (`{query}`), ALL_DONE=5, ERROR=6 y Q2_IMAGE=7 (metadatos acotados seguidos del cuerpo crudo).
ALL_DONE solo llega despues del fin de entrada y de las cinco consultas.
El gateway cierra entonces el socket; el cliente exige ese cierre y falla ante resultados posteriores o finales incompletos.

Los resultados se escriben progresivamente en `q1.jsonl` a `q5.jsonl`. Q2 recibe metadatos y un cuerpo de bytes crudos en bloques acotados,
guarda cada imagen en `images/<sha256>.png` y escribe `[name, url, sha256, cantidad_bytes]` en su JSONL.
Al terminar correctamente se escribe `summary.json`, con filas enviadas, filas recibidas y consultas completas.
Para conservar resultados de un cliente normal en Docker hay que montar `RESULT_DIR` en el host. El compose ya lo hace con `client_0` en `results/client_0/`.


## Demo

1. Subsets con dos clientes:

```
make run-subsets
make hashes-subsets
```

2. Dataset de Kaggle reducido a 100.000 filas por idioma, con `CLIENT_0_ROWS=100000` en `nodes.env`:

```
export DATASET_ROWS_PER_PATTERN=100000
make expected
make run
make hashes EXPECTED=/results/expected
make compare EXPECTED=/results/expected
unset DATASET_ROWS_PER_PATTERN
```
