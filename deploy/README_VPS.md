# Deploy VPS (Ubuntu)

## 1) Preparar entorno
```bash
sudo apt update
sudo apt install -y python3 python3-venv git
sudo mkdir -p /opt/binary_analysis_bot
sudo chown -R $USER:$USER /opt/binary_analysis_bot
```

## 2) Copiar proyecto e instalar deps
```bash
cd /opt/binary_analysis_bot
python3 -m venv .venv
source .venv/bin/activate
pip install -U pip
pip install -r requirements.txt
# Opcional IQ Option:
# pip install -r requirements-iqoption.txt
cp .env.example .env
```

## 3) Configurar `.env`
Campos minimos:
- `BOT_PROVIDER`
- `BOT_SYMBOL`
- `BOT_INTERVAL`
- `UI_EXTERNAL_BACKEND=true`

Si usaras IQ Option para minimizar latencia:
- `IQOPTION_PREFER_STREAM=true`
- `IQOPTION_POLL_INTERVAL_SEC=0.6`
- `IQOPTION_ACTIVE_CACHE_TTL_SEC=300`

## 4) Instalar servicios systemd
```bash
sudo cp deploy/systemd/binary-bot-backend.service /etc/systemd/system/
sudo cp deploy/systemd/binary-bot-ui.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable binary-bot-backend
sudo systemctl enable binary-bot-ui
sudo systemctl start binary-bot-backend
sudo systemctl start binary-bot-ui
```

## 5) Verificar
```bash
sudo systemctl status binary-bot-backend
sudo journalctl -u binary-bot-backend -f
sudo journalctl -u binary-bot-ui -f
```

## 6) Reinicios y cambios
Al cambiar `.env` o codigo:
```bash
sudo systemctl restart binary-bot-backend
sudo systemctl restart binary-bot-ui
```

## Notas operativas
- Backend y UI estan desacoplados.
- El backend escribe estado vivo en `STATE_PATH` (default `data/runtime_state.json`).
- Streamlit en VPS debe usar `Use external backend state`.
- IQ Option es adaptador no oficial y menos estable; usar reconexion y monitoreo.
