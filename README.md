# Binary Analysis Bot V6 (Realtime + VPS Ready)

Bot de analisis para binarias orientado a **prediccion y alerta** (no auto-trading).

## Que mejora esta version
- Arquitectura realtime con motor desacoplado de la UI.
- REST solo para bootstrap historico y contexto.
- Streaming/polling vivo por proveedor con reconexion y backoff.
- Senales por etapas (15s / 10s / 5s) para la **siguiente vela**.
- Decision congelada antes del cierre de la vela actual.
- Scoring separado:
  - `directional_bias`
  - `analysis_confidence`
  - `entry_score`
  - `tradable_now`
  - `blocked_by`
- Filtro NO TRADE por penalizaciones (menos bloqueos duros).
- Ranking de activos rentables por proveedor (`bybit/binance/iqoption`).
- Persistencia SQLite con capa preparada para migrar a PostgreSQL.
- Modo backend 24/7 + UI modo solo visualizacion para VPS.

## Arquitectura
- `providers/`
  - `base_provider.py`: interfaz comun.
  - `bybit_provider.py`: REST + WebSocket + heartbeat + backoff.
  - `binance_provider.py`: REST + WebSocket + heartbeat + backoff.
  - `iqoption_provider.py`: adaptador opcional (no oficial), fallback polling + reconexion.
- `core/realtime_engine.py`
  - cola de eventos, candle builder en memoria, stages pre/confirm/final.
  - sincronizacion temporal (`core/time_sync.py`).
  - metricas de latencia (`core/latency.py`).
  - prediccion, scoring y recomendaciones.
- `core/prediction_engine.py`
  - sesgo direccional + confianza analitica + score de entrada.
  - riesgos ponderados con penalizaciones.
- `core/recommendation_engine.py`
  - filtro de rentabilidad por muestra/winrate segmentado.
  - recomendador y mensajes de operabilidad.
- `core/performance_analytics.py`
  - winrate/EV/PF y ranking por proveedor-activo-timeframe.
- `core/storage.py`
  - `signal_events` con campos de decision, latencia y resultados.
- `app/backend_service.py`
  - runner 24/7 headless para VPS.
- `app/streamlit_app.py`
  - dashboard, incluye modo `Use external backend state`.

## Instalacion local (Windows/Linux)
```bash
python -m venv .venv
. .venv/bin/activate  # Linux/macOS
# .venv\Scripts\activate  # Windows
python -m pip install -U pip
python -m pip install -r requirements.txt
```
Si usaras IQ Option, instala extras:
```bash
python -m pip install -r requirements-iqoption.txt
```

## Configuracion
1. Copia `.env.example` a `.env`.
2. Ajusta al menos:
   - `BOT_PROVIDER`
   - `BOT_SYMBOL`
   - `BOT_INTERVAL`
3. Si usas IQ Option:
   - `IQOPTION_EMAIL`
   - `IQOPTION_PASSWORD`
4. Si quieres Bybit linear/perp:
   - `BYBIT_CATEGORY=linear`

Tambien puedes usar `config.toml` para valores base; `.env` tiene prioridad.

### Tuning de latencia para IQ Option
- `IQOPTION_PREFER_STREAM=true`: intenta stream de velas websocket interno del cliente.
- `IQOPTION_POLL_INTERVAL_SEC=0.6`: fallback polling (sube a `0.8-1.0` si tu VPS se satura).
- `IQOPTION_ACTIVE_CACHE_TTL_SEC=300`: evita refrescar metadata de activos en cada request.
- `IQOPTION_ACCOUNT_TYPE=PRACTICE|REAL`.

## Ejecucion recomendada (desacoplada)
### 1) Backend realtime
```bash
python app/backend_service.py
```

### 2) UI solo lectura del backend
```bash
streamlit run app/streamlit_app.py
```
- En sidebar:
  - activar `Use external backend state`
  - `Backend state file`: `data/runtime_state.json`

## Ejecucion todo-en-uno (desarrollo)
```bash
streamlit run app/streamlit_app.py
```
Y usar botones Start/Stop del engine embebido.

## Deploy en VPS Ubuntu (systemd)
Guia extendida: `deploy/README_VPS.md`

### 1) Preparar servidor
```bash
sudo apt update
sudo apt install -y python3 python3-venv git
sudo mkdir -p /opt/binary_analysis_bot
sudo chown -R $USER:$USER /opt/binary_analysis_bot
```

### 2) Copiar proyecto e instalar
```bash
cd /opt/binary_analysis_bot
python3 -m venv .venv
source .venv/bin/activate
pip install -U pip
pip install -r requirements.txt
cp .env.example .env
```

### 3) Configurar servicios
```bash
sudo cp deploy/systemd/binary-bot-backend.service /etc/systemd/system/
sudo cp deploy/systemd/binary-bot-ui.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable binary-bot-backend
sudo systemctl enable binary-bot-ui
sudo systemctl start binary-bot-backend
sudo systemctl start binary-bot-ui
```

### 4) Revisar estado/logs
```bash
sudo systemctl status binary-bot-backend
sudo journalctl -u binary-bot-backend -f
sudo journalctl -u binary-bot-ui -f
```

## Latencia y estabilidad
Se registran y exponen:
- `exchange_time_ms`
- `local_time_ms`
- `tick_received_time_ms`
- `candle_open_time_ms`
- `candle_close_time_ms`
- `signal_generated_time_ms`
- `data_delay_ms`
- `processing_delay_ms`
- `lead_time_before_close_ms`
- `websocket_delay_estimate_ms`

## Activos mas rentables por proveedor
El dashboard muestra:
- Top activos recomendados para el proveedor seleccionado.
- Campos: `asset`, `timeframe`, `winrate`, `adjusted_winrate`, `sample_size_score`, `profitability_score`, `current_tradability`, etc.
- Si hay poca data: etiqueta `histórico insuficiente` / `ranking provisional`.

## Importante
- Este proyecto **NO ejecuta ordenes**.
- Solo analiza, predice y alerta.
- IQ Option usa integracion comunitaria no oficial; puede romperse por cambios externos.
