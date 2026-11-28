#!/usr/bin/env bash
# Se ejecuta DENTRO de la EC2 (Session Manager), después de instalar_ec2.sh:   bash nube/instalar_servicio.sh
# Crea el servicio systemd que lanza nube/corrida_automatica.sh cada vez que la instancia se enciende.
set -euo pipefail
REPO="$(cd "$(dirname "$0")/.." && pwd)"
chmod +x "$REPO/nube/corrida_automatica.sh"
sudo tee /etc/systemd/system/osiptel-corrida.service >/dev/null <<UNIDAD
[Unit]
Description=OSIPTEL G11 - corrida automatica (stream -> pipeline -> apagado)
After=network-online.target
Wants=network-online.target

[Service]
Type=oneshot
User=$(id -un)
WorkingDirectory=$REPO
ExecStart=/bin/bash $REPO/nube/corrida_automatica.sh
TimeoutStartSec=infinity

[Install]
WantedBy=multi-user.target
UNIDAD
sudo systemctl daemon-reload
sudo systemctl enable osiptel-corrida.service
echo "Servicio instalado y habilitado (usuario $(id -un), repo $REPO)."
echo "Ver una corrida:  journalctl -u osiptel-corrida -f      · Evitar el apagado:  touch $REPO/.no_apagar"
