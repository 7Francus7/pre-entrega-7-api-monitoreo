# Capturas de Phoenix

Corrida del 26/12/2026 con cinco peticiones concurrentes, Redis Cloud y `gemini-3.5-flash-lite`.

- `01-latencia-p95.png`: percentiles de latencia de las cinco trazas (p95 = 10,84 s).
- `02-costo-por-ejecucion.png`: latencia, tokens y costo de cada ejecución.
- `03-traza-tokens-y-costo.png`: llamada al modelo dentro del nodo `finish`.
- `04-traza-nodos.png`: recorrido del grafo, nodo por nodo.
- `05-aprobacion-humana.png`: sesión con las dos trazas de un trabajo aprobado, antes y después de la pausa.
