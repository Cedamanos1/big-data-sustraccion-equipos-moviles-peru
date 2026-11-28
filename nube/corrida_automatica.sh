#!/usr/bin/env bash
# Corrida automática en la EC2. La lanza systemd al encender la instancia (ver nube/instalar_servicio.sh):
#   stream de Bronze + pipeline incremental -> segunda pasada tras unos minutos -> log a CloudWatch -> apagado.
# Se apaga sola salvo que haya una sesión de Session Manager abierta o exista el archivo .no_apagar en la raíz del repo.
set -uo pipefail
cd "$(dirname "$0")/.."
source /etc/profile.d/osiptel.sh
source .venv/bin/activate
mkdir -p logs
LOG="logs/corrida-$(date +%Y%m%d-%H%M%S).log"
GRACIA="${GRACIA_SEGUNDOS:-300}"      # espera antes de la 2.ª pasada, por si llegó otro archivo justo después del primero

id_instancia() {   # la instancia exige IMDSv2 (con token)
  local t; t="$(curl -s -m 2 -X PUT http://169.254.169.254/latest/api/token -H 'X-aws-ec2-metadata-token-ttl-seconds: 60' 2>/dev/null)"
  curl -s -m 2 -H "X-aws-ec2-metadata-token: $t" http://169.254.169.254/latest/meta-data/instance-id 2>/dev/null
}

pasada() {   # una pasada = el stream detecta lo nuevo en bronze/raw y, si hay algo, corre el pipeline incremental
  echo "[CORRIDA] pasada $1 · $(date -Is)"
  python src/streaming_bronze.py --procesar
}

principal() {
  echo "[CORRIDA] inicio · $(date -Is) · instancia $(id_instancia)"
  pasada 1 || { echo "[CORRIDA] FALLO en la pasada 1"; return 1; }
  sleep "$GRACIA"
  pasada 2 || { echo "[CORRIDA] FALLO en la pasada 2"; return 1; }
  echo "[CORRIDA] OK · $(date -Is)"
}

principal 2>&1 | tee "$LOG"
RC=${PIPESTATUS[0]}

python src/nube.py log-cloudwatch "$LOG" || echo "[CORRIDA] no se pudo enviar el log a CloudWatch"

if [ -f .no_apagar ]; then
  echo "[CORRIDA] .no_apagar presente: la instancia sigue encendida"
elif pgrep -f ssm-session-worker >/dev/null; then
  echo "[CORRIDA] hay una sesión abierta: la instancia sigue encendida (apágala al terminar)"
else
  echo "[CORRIDA] apagando la instancia en 1 minuto"
  sudo -n shutdown -h +1 "OSIPTEL G11: corrida terminada"
fi
exit "$RC"
