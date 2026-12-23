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
  G -.-> L[LangSmith]
```

El endpoint encola y devuelve HTTP 202 con un ID. El worker consume la cola y guarda el estado en Redis. La acción `publish` requiere aprobación antes de persistir el informe publicado. La publicación de este prototipo consiste en guardar el resultado en el job. El análisis normal es de solo lectura.

El worker recupera los mensajes pendientes de su consumidor al reiniciar. La ejecución reanuda desde el checkpoint cuando corresponde. Los errores se registran como `FAILED`. Esta versión está pensada para **una instancia de API con un consumidor**. Para varias réplicas habría que distribuir consumidores y coordinar la recuperación de trabajos.

## Inicio con Docker

Requiere Docker Compose. Copiá el archivo de ejemplo y levantá los servicios.

```bash
cp .env.example .env
docker compose up --build -d
```

La documentación interactiva está en [localhost:8000/docs](http://localhost:8000/docs). Para detener los servicios usá `docker compose down`. El volumen de Redis conserva los datos.

## Inicio local

Usá Python 3.12 o superior y Redis 8 con los módulos JSON y Search disponibles.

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

## API y aprobación

- `POST /tasks` recibe `{"query":"Ventas 2025-01 y 2026-01","action":"analyze"}`.
- `GET /tasks/{job_id}` devuelve el estado y el resultado cuando termina.
- Para probar la pausa, enviá la misma consulta con `"action":"publish"`. Esperá el estado `WAITING_APPROVAL`.
- `POST /tasks/{job_id}/approve` recibe `{"approved":true}` o `{"approved":false}`. El worker reanuda el mismo hilo de LangGraph. La aprobación duplicada devuelve HTTP 409.

Los estados posibles son `PENDING`, `RUNNING`, `WAITING_APPROVAL`, `DONE`, `REJECTED` y `FAILED`.

## Observabilidad y cinco solicitudes

1. Creá un proyecto en [LangSmith](https://smith.langchain.com/) y configurá en tu archivo local `.env` las variables `LANGSMITH_TRACING=true`, `LANGSMITH_API_KEY` y `LANGSMITH_PROJECT`.
2. Para obtener tokens y costos reales, configurá `ENABLE_LLM=true`, `OPENAI_API_KEY` y `OPENAI_MODEL`. La síntesis invoca el modelo y genera consumo facturable. Sin LLM, el sistema funciona con reglas y no produce tokens de modelo.
3. Reiniciá la API para cargar la configuración. Ejecutá `python scripts/load_test.py` con la API levantada. Envía cinco solicitudes concurrentes y muestra sus IDs y el p95 de espera del cliente.
4. En LangSmith, filtrá el proyecto y el intervalo de la corrida. Revisá el costo por ejecución en las trazas del modelo y el p95 de latencia en las estadísticas. Expandí una traza para ver los nodos y los tokens.
5. Guardá capturas reales del dashboard y de la traza expandida en `screenshots/`.

**Evidencia pendiente**. No se incluyen capturas de dashboard ni costos medidos sin credenciales de LangSmith y del proveedor. El p95 del script mide la espera del cliente y puede diferir del p95 de las trazas.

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
- `app/observability.py` configura las trazas de cada trabajo.
- `scripts/load_test.py` ejecuta las cinco solicitudes.

La validación del módulo 6 descarta evidencia inconsistente y solicita recálculos al analista hasta el límite de delegaciones. Los checkpoints conservan el estado del grafo durante la pausa humana.
