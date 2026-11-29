# Suite completa con un cliente

Desde la raiz del repositorio:

```bash
make test-full
```

El host necesita Python 3, Docker Compose, acceso a Internet y espacio para la particion, los archivos temporales,
los resultados y las imagenes Docker. Las dependencias Python del procesamiento se ejecutan dentro de las imagenes
del proyecto. El ZIP de entrada se monta en modo lectura y no se extrae completo.

Para otra ubicacion o un plazo mayor por etapa:

```bash
python3 -m tests.full_suite.run \
  --archive /ruta/distr_dataset.zip \
  --artifacts /ruta/artefactos \
  --timeout 14400
```

`make test` omite esta prueba pesada. `tests/test_results_delivery.py` y `tests/test_full_suite_reference.py`
verifican rapidamente la entrega y el comparador, incluyendo duplicados, imagenes corruptas y orden de Q4.
`tests/test_reference_scenarios.py` verifica expectativas escritas a mano para fechas limite, entradas vacias,
palabras repetidas, filtros de Q2, empates de Q4 y casos de Q5 sin historicos, con promedio cero o igualdad exacta.
Estos casos pequenos complementan la particion real; no implican que todos aparezcan en sus 2 GB.

`make test-publisher` usa un RabbitMQ aislado para verificar que los mismos publicadores de cola, control y
marcadores Q2 sobreviven tres timeouts de heartbeat sin envios, EOF enviados por primera vez, confirmaciones
del broker y fallos de enrutamiento sin repetir un broadcast parcial. Tambien detiene y reinicia el broker
en una fase separada para verificar descarte ocioso, errores sin reintento automatico y reapertura perezosa.
Guarda siempre logs del cliente y broker en `.artifacts/publisher/`; la fase sana falla ante cierres por
heartbeat, resets o tracebacks inesperados. Los errores de la caida intencional se guardan por separado.

## Datos y expectativas

La particion apunta a 2.000.000.000 bytes Parquet, con tolerancia de 2 MiB por limites de los grupos de filas.
Se reparte aproximadamente mitad ingles y mitad frances. Proyecta las ocho columnas de entrada y conserva sus
valores originales. No modifica articulos ni repite filas para llenar espacio. Excluye registros cuyos campos
de texto principales superan 256 KiB para respetar los limites del transporte.

Un orden de archivos con semilla fija selecciona articulos anteriores y posteriores a 2021, fechas y abstracts
faltantes, palabras comunes y exclusivas y candidatos de Q5 por ambos lados del promedio. Selecciona 5 articulos
por idioma con imagenes reales descargables para Q2 y excluye los demas candidatos de Q2 para acotar el trafico.
La eleccion inicial depende de la disponibilidad HTTP. Una vez creado, el manifest congela exactamente la particion:
lista partes, tamanios, conteos y SHA-256, y `provenance.jsonl` identifica cada fila dentro del ZIP original.

Los metadatos de los probes HTTP se conservan en `image-selection.jsonl` para no repetir toda la seleccion si falla.
Al terminar cada idioma se guarda un checkpoint. Si falla el siguiente idioma, se verifican y conservan las
partes completas y se vuelve a seleccionar solo el idioma pendiente. Sin manifest ni checkpoint, una particion
esta incompleta y se debe quitar su directorio `dataset` o usar otro directorio de artefactos.
Una particion completa se reutiliza solo despues de verificar los checksums.
Tambien se verifican los CRC de los miembros originales del ZIP antes de reutilizarla.

Antes de iniciar la aplicacion, el oracle lee los archivos Parquet con PyArrow y acumula los resultados esperados
en archivos JSONL. Ordena los archivos por bloques y combina esos bloques en disco para contar palabras y comparar
resultados sin cargar toda la particion en memoria. La cache de Q2 conserva los bytes originales
en blobs inmutables `blobs/<sha256>.bin`; el cliente los guarda como `images/<sha256>.png`.
El oracle no importa los clasificadores ni funciones de consulta de produccion.
Congela las stopwords de la imagen del Text processor, cuenta palabras
distintas para Q5 y compara exactamente contra el promedio como fraccion entera. Verifica cobertura positiva de
las cinco consultas, negativas de Q3/Q5 y 20 resultados de Q4.
Ademas exporta `expected/q1.jsonl` hasta `q5.jsonl`, incluidos los duplicados esperados. `expected/scenarios.json`
indica el conteo y ejemplos por escenario: `covered` si aparece o `absent_from_this_partition` si no aparece.
Por ejemplo, una particion con promedio historico no entero no puede cubrir un conteo exactamente igual al promedio;
esa regla se verifica con un caso pequeno de expectativa conocida.

Q2 usa descargas HTTP reales tanto para el oracle como para los nodos. Se comparan SHA-256 y cantidad de bytes
de cada archivo recibido. El oracle siempre descarga en vivo; los nodos pueden reutilizar su cache de imagenes.
Los descargadores conservan archivos y journals privados. Los nodos `image_cache` comparten el volumen
de cache del proyecto aislado; Bully elige al lider y el bloqueo del volumen impide escritores simultaneos.
Cada cache verifica e inicializa automaticamente su volumen vacio al arrancar. Los GET/SET usan RabbitMQ
y los archivos de cache se transfieren por TCP. Los resultados llegan al gateway por BEGIN/CHUNK/END;
END tambien se enruta a `q2_cache_requests` mediante el exchange `q2_result_markers`. El gateway entrega
metadata y bytes crudos al cliente, sin emitir consultas de estado ni avisos internos de fin.

No hay limite de tamanio total por imagen: lectura, hash y escritura usan buffers acotados. Cada downloader
realiza como maximo cinco intentos HTTP, con esperas de 15, 30, 45 y 60 segundos; fallar el quinto produce SKIP.
Los reintentos de cache/TCP/publicacion no consumen ese presupuesto. El oracle usa independientemente
la misma cantidad y esperas para las descargas HTTP. `DOWNLOAD_INTERVAL_SECONDS` (`0` por defecto)
permite agregar un intervalo minimo entre peticiones. Retry-After no reemplaza las esperas fijas.
Cada ejecucion aislada usa una cache nueva salvo que el runner reducido reciba `--cache-dir`.
No hay servidor de imagenes grabadas. Una imagen modificada entre la captura del oracle y la ejecucion
o resultados faltantes hacen fallar la comparacion; las expectativas no se ajustan a la salida observada.

## Ejecucion y comparacion

Cada ejecucion crea un proyecto Compose aislado sin puertos publicados. Espera todos los consumidores y bindings
de control, y despues arranca exactamente un cliente real con la particion montada en modo lectura.
Las comprobaciones de disponibilidad no abren sesiones de cliente. Los resultados regresan por el mismo socket
TCP mientras continua el envio de articulos. Se exige QUERY_DONE para Q1–Q5, ALL_DONE y cierre del socket.
Mientras el cliente corre, el runner revisa los workers cada dos segundos y muestra los conteos recibidos cada
30 segundos. Si un worker termina o queda unhealthy, interrumpe la prueba y conserva el diagnostico.

Q1, Q2, Q3 y Q5 se comparan como multiconjuntos completos: un resultado duplicado, faltante o adicional falla.
Q4 debe coincidir tambien en el orden, incluida la regla de desempate alfabetico. Se verifican los archivos de
imagen recibidos y el conteo de filas enviado por el cliente. Los logs deben mostrar una sola sesion aceptada.
Tambien se exige que las colas queden vacias y que el gateway no descarte resultados fuera de una sesion activa.

Los contenedores y volumenes del proyecto aislado se eliminan al finalizar. Los artefactos permanecen en
`.artifacts/full-suite/`, ignorado por Git:

- `dataset/`: particion, manifest y procedencia.
- `runs/<fecha>/expected/`: resultados JSONL de Q1–Q5, metadatos de imagenes en
  `images.json`, resumen y `scenarios.json`.
- `runs/<fecha>/actual/`: JSONL e imagenes recibidos por el cliente y su resumen.
- `runs/<fecha>/report.json`: comparacion por consulta, con ejemplos de diferencias si las hay.
- `runs/<fecha>/client.log`, `containers.log`, `queues.txt`: diagnostico del sistema real.
- `latest.json`: enlace al ultimo informe exitoso.

Las opciones `--target-bytes` y `--images-per-language` permiten probar el runner con un conjunto menor en otro
directorio de artefactos. Una ejecucion reducida no reemplaza la prueba completa de 2 GB.

`make test-reduced` corre los tests y el sistema completo con los dos subsets de 15 articulos, comparando
Q1–Q5 y verificando en streaming el hash y tamanio de los archivos recibidos. `make test-q2-live` verifica Q2 en una
primera ejecucion con cache vacia y otra con cache cargada; la segunda no debe hacer pedidos HTTP.
Sus runners estan en `tests/full_reduced/` y `tests/q2_live/`; los resultados se guardan en `.artifacts/`.
Si las imagenes ya estan construidas, `python3 -m tests.full_reduced.run --no-build` y
`python3 -m tests.q2_live.run --no-build` permiten reutilizarlas.
Ambos aceptan `--timeout` para el plazo de los clientes (900 segundos por defecto); ese plazo de prueba
es independiente del presupuesto fijo de cinco intentos HTTP del descargador.
El runner reducido acepta `--cache-dir /ruta/cache` con un volumen de cache v2 valido y sin otro sistema usandolo,
para verificar el pipeline con imagenes ya descargadas
sin repetir los pedidos HTTP. Sin esa opcion, cada ejecucion reducida comienza con una cache vacia.
