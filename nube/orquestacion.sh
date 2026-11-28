#!/usr/bin/env bash
# Orquestación por eventos + monitoreo. Se ejecuta UNA vez desde AWS CloudShell:   bash nube/orquestacion.sh [correo]
#   S3 (bronze/raw/ recibe un archivo) -> EventBridge -> Lambda -> enciende la EC2 -> corrida_automatica.sh -> se apaga
#   CloudWatch Logs (log de cada corrida) + métrica y alarma si una corrida falla (aviso por correo si se pasa uno)
# Es repetible: lo que ya existe se actualiza. No modifica el pipeline.
set -euo pipefail
export AWS_PAGER=""
CORREO="${1:-}"
REGION="${AWS_REGION:-us-east-2}"; export AWS_DEFAULT_REGION="$REGION"
CUENTA="$(aws sts get-caller-identity --query Account --output text)"
PREFIJO="osiptel-g11-${CUENTA}"; BRONZE="${PREFIJO}-bronze"
FN="osiptel-g11-encender-ec2"; ROL_FN="osiptel-g11-lambda-encender"; REGLA="osiptel-g11-archivo-nuevo"
GRUPO="/osiptel-g11/corridas"; ALARMA="osiptel-g11-corrida-fallida"; ROL_EC2="osiptel-g11-ec2"
ID="$(aws ec2 describe-instances --filters Name=tag:Name,Values=osiptel-g11 Name=instance-state-name,Values=pending,running,stopping,stopped \
      --query 'Reservations[0].Instances[0].InstanceId' --output text)"
[ "$ID" != "None" ] || { echo "No encuentro la instancia osiptel-g11 (¿corriste crear_infra.sh?)"; exit 1; }
echo "Región $REGION · cuenta $CUENTA · bucket $BRONZE · instancia $ID"

echo "== 1/5 Función Lambda que enciende la EC2 (rol con permiso solo sobre esa instancia) =="
cat > /tmp/conf_lambda.json <<J
{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"lambda.amazonaws.com"},"Action":"sts:AssumeRole"}]}
J
cat > /tmp/perm_lambda.json <<J
{"Version":"2012-10-17","Statement":[
 {"Effect":"Allow","Action":"ec2:StartInstances","Resource":"arn:aws:ec2:${REGION}:${CUENTA}:instance/${ID}"},
 {"Effect":"Allow","Action":"ec2:DescribeInstances","Resource":"*"}]}
J
if ! aws iam get-role --role-name "$ROL_FN" >/dev/null 2>&1; then
  aws iam create-role --role-name "$ROL_FN" --assume-role-policy-document file:///tmp/conf_lambda.json >/dev/null
  NUEVO_ROL=1
fi
aws iam attach-role-policy --role-name "$ROL_FN" --policy-arn arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole
aws iam put-role-policy --role-name "$ROL_FN" --policy-name encender-ec2 --policy-document file:///tmp/perm_lambda.json
mkdir -p /tmp/lambda_osiptel && cat > /tmp/lambda_osiptel/lambda_function.py <<'PY'
import os
import boto3

ec2 = boto3.client("ec2")


def handler(event, context):
    """Llega un archivo nuevo a bronze/raw/: si la EC2 está apagada, la enciende (el servicio systemd hace el resto)."""
    key = event.get("detail", {}).get("object", {}).get("key", "")
    if key.endswith("/"):                       # creación de una "carpeta" vacía en la consola: se ignora
        return {"omitido": key}
    iid = os.environ["INSTANCE_ID"]
    estado = ec2.describe_instances(InstanceIds=[iid])["Reservations"][0]["Instances"][0]["State"]["Name"]
    print(f"archivo nuevo: {key} · instancia {iid} en estado {estado}")
    if estado == "stopped":
        ec2.start_instances(InstanceIds=[iid])
        return {"encendida": iid, "archivo": key}
    return {"sin_cambio": estado, "archivo": key}
PY
(cd /tmp/lambda_osiptel && python3 -c "import zipfile; z=zipfile.ZipFile('/tmp/lambda_osiptel.zip','w',zipfile.ZIP_DEFLATED); z.write('lambda_function.py'); z.close()")
ARN_ROL="arn:aws:iam::${CUENTA}:role/${ROL_FN}"
if aws lambda get-function --function-name "$FN" >/dev/null 2>&1; then
  aws lambda update-function-code --function-name "$FN" --zip-file fileb:///tmp/lambda_osiptel.zip >/dev/null
  aws lambda wait function-updated --function-name "$FN"
  aws lambda update-function-configuration --function-name "$FN" --environment "Variables={INSTANCE_ID=$ID}" >/dev/null
else
  [ -z "${NUEVO_ROL:-}" ] || { echo "   esperando a que el rol se propague…"; sleep 15; }
  aws lambda create-function --function-name "$FN" --runtime python3.12 --handler lambda_function.handler \
    --role "$ARN_ROL" --zip-file fileb:///tmp/lambda_osiptel.zip --timeout 30 \
    --environment "Variables={INSTANCE_ID=$ID}" >/dev/null
fi
aws lambda wait function-active --function-name "$FN"
ARN_FN="$(aws lambda get-function --function-name "$FN" --query Configuration.FunctionArn --output text)"
echo "   $ARN_FN"

echo "== 2/5 S3 envía sus eventos a EventBridge =="
aws s3api put-bucket-notification-configuration --bucket "$BRONZE" --notification-configuration '{"EventBridgeConfiguration":{}}'

echo "== 3/5 Regla de EventBridge: objeto nuevo en raw/ -> Lambda =="
cat > /tmp/patron.json <<J
{"source":["aws.s3"],"detail-type":["Object Created"],"detail":{"bucket":{"name":["${BRONZE}"]},"object":{"key":[{"prefix":"raw/"}]}}}
J
ARN_REGLA="$(aws events put-rule --name "$REGLA" --event-pattern file:///tmp/patron.json --state ENABLED --query RuleArn --output text)"
aws lambda add-permission --function-name "$FN" --statement-id eventbridge-bronze --action lambda:InvokeFunction \
  --principal events.amazonaws.com --source-arn "$ARN_REGLA" >/dev/null 2>&1 || true     # ya existe si se repite
aws events put-targets --rule "$REGLA" --targets "Id=encender-ec2,Arn=$ARN_FN" >/dev/null
echo "   $ARN_REGLA"

echo "== 4/5 CloudWatch: grupo de logs, métrica de fallos y alarma =="
aws logs create-log-group --log-group-name "$GRUPO" 2>/dev/null || true
aws logs put-retention-policy --log-group-name "$GRUPO" --retention-in-days 30
aws logs put-metric-filter --log-group-name "$GRUPO" --filter-name corridas-fallidas \
  --filter-pattern '"[CORRIDA] FALLO"' \
  --metric-transformations metricName=CorridasFallidas,metricNamespace=OSIPTEL/G11,metricValue=1,defaultValue=0
ACCION=()
if [ -n "$CORREO" ]; then
  TOPICO="$(aws sns create-topic --name osiptel-g11-alertas --query TopicArn --output text)"
  aws sns subscribe --topic-arn "$TOPICO" --protocol email --notification-endpoint "$CORREO" >/dev/null
  ACCION=(--alarm-actions "$TOPICO")
  echo "   te llegará un correo de AWS para confirmar la suscripción a $CORREO"
fi
aws cloudwatch put-metric-alarm --alarm-name "$ALARMA" --namespace OSIPTEL/G11 --metric-name CorridasFallidas \
  --statistic Sum --period 300 --evaluation-periods 1 --threshold 1 --comparison-operator GreaterThanOrEqualToThreshold \
  --treat-missing-data notBreaching "${ACCION[@]}"

echo "== 5/5 La EC2 puede escribir sus logs (solo en ese grupo) =="
cat > /tmp/perm_logs.json <<J
{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["logs:CreateLogStream","logs:PutLogEvents","logs:DescribeLogStreams"],
 "Resource":"arn:aws:logs:${REGION}:${CUENTA}:log-group:${GRUPO}:*"}]}
J
aws iam put-role-policy --role-name "$ROL_EC2" --policy-name osiptel-g11-logs --policy-document file:///tmp/perm_logs.json

cat <<FIN

LISTO. Siguiente, DENTRO de la EC2 (Session Manager):
  cd ~/proyecto && git pull --ff-only && bash nube/instalar_servicio.sh
Prueba: apaga la instancia, sube a s3://${BRONZE}/raw/<fuente>/ un archivo con nombre nuevo y mira cómo se enciende sola.
FIN
