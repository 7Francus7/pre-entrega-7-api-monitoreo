# Pre-entrega 7 · API multiagente y monitoreo

API asíncrona con FastAPI, Redis Streams, checkpoints de LangGraph y aprobación humana. Reutiliza el [orquestador de la entrega 6](https://github.com/7Francus7/pre-entrega-6-orquestador), incluido en `graph.py` y `agents/`.

## Arquitectura

```mermaid
flowchart TD
  C[Cliente] -->|POST /tasks| API[FastAPI]
  API --> Q[(Redis Stream)]
  Q --> W[Worker asíncrono]
  W --> G[LangGraph]
  G --> M[Supervisor y especialistas]
  M --> H{Publicación crítica}
  H -->|Sí| I[Interrupt aprobación]
  H -->|No| F[Finalizar]
  I -->|Decisión externa| P[Publicar o rechazar]
  G <--> R[(Checkpoints Redis)]
  W --> J[(Estado del job en Redis)]
  G -.-> L[Arize Phoenix]
```

El endpoint encola y devuelve HTTP 202 con un ID. El worker consume la cola y guarda el estado en Redis. La acción `publish` requiere aprobación antes de persistir el informe publicado. La publicación de este prototipo consiste en guardar el resultado en el job. El análisis normal es de solo lectura.

El worker recupera los mensajes pendientes de su consumidor al reiniciar. La ejecución reanuda desde el checkpoint cuando corresponde. Los errores se registran como `FAILED`. Corre hasta `WORKER_CONCURRENCY` trabajos a la vez (5 por defecto) dentro del mismo event loop. Esta versión está pensada para **una instancia de API con un consumidor**. Para varias réplicas habría que distribuir consumidores y coordinar la recuperación de trabajos.

## Inicio con Docker

Requiere Docker Compose. Copiá el archivo de ejemplo y levantá los servicios.

```bash
cp .env.example .env   # completar GOOGLE_API_KEY
docker compose up --build -d
```

Levanta Redis, Phoenix y la API. La documentación interactiva está en [localhost:8000/docs](http://localhost:8000/docs) y el dashboard de trazas en [localhost:6006](http://localhost:6006). Para detener los servicios usá `docker compose down`. El volumen de Redis conserva los datos.

## Inicio local

Usá Python 3.12 o superior y Redis 8 con los módulos JSON y Search, que necesita `AsyncRedisSaver`. Si no tenés Docker, sirve una base gratis de [Redis Cloud](https://redis.io/try-free/): copiá su URL en `REDIS_URL` con el formato `redis://default:CLAVE@HOST:PUERTO`.

```bash
python -m venv .venv
# PowerShell
.\.venv\Scripts\Activate.ps1
# Linux o macOS
# source .venv/bin/activate
python -m pip install -r requirements.txt
cp .env.example .env
uvicorn app.main:app --port 8000
```

Phoenix corre aparte, en otra terminal y con su propio entorno porque trae muchas dependencias. Conviene levantarlo antes que la API:

```bash
uvx --from arize-phoenix==23.2.0 phoenix serve
```

## API y aprobación

- `POST /tasks` recibe `{"query":"Ventas 2025-01 y 2026-01","action":"analyze"}`.
- `GET /tasks/{job_id}` devuelve el estado y el resultado cuando termina.
- Para probar la pausa, enviá la misma consulta con `"action":"publish"`. Esperá el estado `WAITING_APPROVAL`.
- `POST /tasks/{job_id}/approve` recibe `{"approved":true}` o `{"approved":false}`. El worker reanuda el mismo hilo de LangGraph. La aprobación duplicada devuelve HTTP 409.

Los estados posibles son `PENDING`, `RUNNING`, `WAITING_APPROVAL`, `DONE`, `REJECTED` y `FAILED`.

## Observabilidad y cinco solicitudes

La API manda las trazas a [Arize Phoenix](https://arize.com/docs/phoenix) con OpenInference. Cada nodo del grafo, cada herramienta y cada llamada al modelo queda como un span. En los trabajos con aprobación hay dos trazas, antes y después de la pausa, agrupadas en la misma sesión con el `job_id`.

1. En `.env` dejá `PHOENIX_COLLECTOR_ENDPOINT` apuntando a Phoenix, `ENABLE_LLM=true` y cargá `GOOGLE_API_KEY` ([se saca gratis en AI Studio](https://aistudio.google.com/apikey)). Sin LLM el sistema funciona con reglas y no hay tokens ni costo.
2. Con Redis, Phoenix y la API levantados, ejecutá `python scripts/load_test.py`. Envía cinco solicitudes concurrentes y muestra sus IDs y el p95 de espera del cliente.
3. En Phoenix abrí el proyecto `pre-entrega-7`. Arriba están el costo total y las latencias, y en la tabla de trazas el costo y la latencia de cada ejecución.

Phoenix calcula el costo con los tokens y el precio de lista del modelo. Con la clave gratuita ese monto no se cobra.

**Evidencia pendiente**: faltan las capturas de la corrida en `screenshots/`.

## Pruebas

```bash
python -m unittest discover -v
```

Las pruebas locales usan Redis simulado y checkpoints en memoria. Para probar la persistencia y reanudación con Redis real, definí `REDIS_TEST_URL` con una instancia de prueba Redis 8 y ejecutá la misma suite. GitHub Actions ejecuta también esa integración con un servicio Redis.

## Estructura

- `app/main.py` expone los endpoints.
- `app/store.py` administra la cola y los estados.
- `app/worker.py` ejecuta los trabajos y registra fallos.
- `app/workflow.py` integra el grafo del módulo 6 y la aprobación.
- `app/hitl.py` contiene la interrupción humana.
- `app/observability.py` conecta la API con Phoenix.
- `requirements.in` lista las dependencias directas y `requirements.txt` las versiones fijas.
- `scripts/load_test.py` ejecuta las cinco solicitudes.

La validación del módulo 6 descarta evidencia inconsistente y solicita recálculos al analista hasta el límite de delegaciones. Los checkpoints conservan el estado del grafo durante la pausa humana.
