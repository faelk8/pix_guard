#!/usr/bin/env bash
# Executa a demonstração ponta a ponta da FASE 5 com um único comando.
#
# Uso:
#   scripts/demo.sh        # zera a demo, roda o fluxo completo e abre o dashboard
#   scripts/demo.sh down   # remove containers, rede e volumes do projeto da demo
#
# A demo usa um projeto Compose próprio (PIXGUARD_DEMO_PROJECT, padrão "pixguard-demo"). Os volumes desse
# projeto são recriados a cada execução, porque os identificadores de lote, captura e runs são fixos e não
# podem ser reaproveitados sobre dados antigos. Outros projetos Compose não são afetados.
set -euo pipefail

cd "$(dirname "$0")/.."

export COMPOSE_PROJECT_NAME="${PIXGUARD_DEMO_PROJECT:-pixguard-demo}"
export PIXGUARD_KAFKA_TOPIC=pixguard.payment_event_v1
export PIXGUARD_KAFKA_BOOTSTRAP_SERVERS=kafka:9092
export PIXGUARD_DASHBOARD_PORT="${PIXGUARD_DASHBOARD_PORT:-8501}"

readonly BATCH=demo-001
readonly CAPTURE=demo-001
readonly SNAPSHOT=demo-001
readonly KAFKA_RUN=demo-kafka-001
readonly OFFLINE_RUN=demo-offline-001
readonly ANALYSIS_A=demo-analysis-001
readonly ANALYSIS_B=demo-analysis-002
readonly DATA=/data/pixguard
readonly ORIGINAL="$DATA/events.jsonl"
readonly EXPORTED="$DATA/captures/$CAPTURE/snapshots/$SNAPSHOT/events.jsonl"
readonly TOTAL_STEPS=9

step() {
  printf '\n==> [%s/%s] %s\n' "$1" "$TOTAL_STEPS" "$2"
}

app() {
  docker compose run --rm --no-deps app "$@"
}

spark() {
  docker compose --profile pipeline run --rm --no-deps pipeline "$@"
}

down() {
  docker compose --profile pipeline down --volumes --remove-orphans
}

if [[ "${1:-}" == "down" ]]; then
  down
  exit 0
fi

step 1 "Zerando o projeto Compose '$COMPOSE_PROJECT_NAME'"
down

step 2 "Construindo as imagens"
docker compose --profile pipeline build app pipeline

step 3 "Subindo o Kafka e criando o tópico"
docker compose up -d --wait kafka
docker compose run --rm --no-deps kafka-topic-init

step 4 "Gerando 100.000 eventos sintéticos (seed 42)"
app pixguard generate --seed 42 --count 100000 --output "$ORIGINAL"

step 5 "Publicando o lote no Kafka"
app pixguard publish --input "$ORIGINAL" --batch-id "$BATCH" --timeout 1800

step 6 "Capturando os offsets 0 a 99.999 e exportando o snapshot"
app pixguard capture --capture-id "$CAPTURE" \
  --topic "$PIXGUARD_KAFKA_TOPIC" --partition 0 --start 0 --end 100000
app pixguard export-capture --capture-id "$CAPTURE" --snapshot-id "$SNAPSHOT"

step 7 "Processando no Spark o snapshot do Kafka e o JSONL original"
spark pixguard-pipeline process --input "$EXPORTED" --run-id "$KAFKA_RUN"
spark pixguard-pipeline process --input "$ORIGINAL" --run-id "$OFFLINE_RUN"

step 8 "Avaliando a regra duas vezes e comparando"
# Os manifestos completos ficam no volume; aqui só interessa o sucesso de cada comando.
spark pixguard-analysis evaluate --source-run-id "$KAFKA_RUN" --analysis-run-id "$ANALYSIS_A" >/dev/null
spark pixguard-analysis evaluate --source-run-id "$KAFKA_RUN" --analysis-run-id "$ANALYSIS_B" >/dev/null
spark pixguard-analysis compare --left "$ANALYSIS_A" --right "$ANALYSIS_B" >/dev/null

step 9 "Subindo o dashboard"
docker compose up -d --wait dashboard

# O resumo lê os manifestos dentro do container e falha se os dois caminhos divergirem.
docker compose run --rm --no-deps -T \
  -e BATCH="$BATCH" -e CAPTURE="$CAPTURE" -e SNAPSHOT="$SNAPSHOT" \
  -e KAFKA_RUN="$KAFKA_RUN" -e OFFLINE_RUN="$OFFLINE_RUN" -e ANALYSIS_A="$ANALYSIS_A" \
  app python - <<'PY'
import json
import os
import sys
from pathlib import Path

data = Path("/data/pixguard")
env = os.environ


def manifest(relative: str) -> dict:
    """Read one JSON manifest from the shared volume."""
    return json.loads((data / relative / "manifest.json").read_text())


publication = manifest(f"publications/{env['BATCH']}")
capture = manifest(f"captures/{env['CAPTURE']}")
snapshot = manifest(f"captures/{env['CAPTURE']}/snapshots/{env['SNAPSHOT']}")
kafka = manifest(f"runs/{env['KAFKA_RUN']}")["counts"]
offline = manifest(f"runs/{env['OFFLINE_RUN']}")["counts"]
analysis = manifest(f"analysis-runs/{env['ANALYSIS_A']}")["counts"]

print("\nResumo da demonstração")
print(f"  Publicação : confirmed={publication['confirmed']} uncertain={publication['uncertain']} "
      f"not_sent={publication['not_sent']}")
print(f"  Captura    : {capture['count']} registros")
print(f"  Snapshot   : {snapshot['counts']['exported']} exportados, "
      f"quarentena={snapshot['counts']['contract_quarantine'] + snapshot['counts']['transport_quarantine']}")
print(f"  {'':10}   {'Kafka':>9} {'Offline':>9}")
for key, label in (("bronze", "Bronze"), ("silver_unique", "Silver"), ("quarantine", "Quarentena"), ("gold", "Gold")):
    print(f"  {label:10} : {kafka[key]:>9} {offline[key]:>9}")
print(f"  Regra      : TP={analysis['TP']} FP={analysis['FP']} FN={analysis['FN']} TN={analysis['TN']}, "
      "duas avaliações equivalentes")

if kafka != offline:
    sys.exit("ERRO: os caminhos Kafka e offline divergiram.")
PY

printf '\nDemonstração concluída. Dashboard: http://localhost:%s\n' "$PIXGUARD_DASHBOARD_PORT"
printf 'Para remover tudo: make demo-down\n'
