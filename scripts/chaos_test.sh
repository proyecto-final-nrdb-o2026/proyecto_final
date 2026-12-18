#!/usr/bin/env bash
# Prueba de caos: con la carga en curso, mata (SIGKILL) el primario de un shard,
# mide la elección automática del nuevo primario, reinicia el nodo y verifica
# que vuelve como SECONDARY. La prueba de carga verifica cero pérdidas.
#
# Uso: bash scripts/chaos_test.sh [shard1RS|shard2RS] [multiplicador] [duración]
set -euo pipefail

cd "$(dirname "$0")/.."
replica_set="${1:-shard1RS}"
multiplier="${2:-100}"
duration="${3:-120}"
case "$replica_set" in
    shard1RS) members=(shard1-1 shard1-2 shard1-3) ;;
    shard2RS) members=(shard2-1 shard2-2 shard2-3) ;;
    *) echo "Replica set desconocido: $replica_set" >&2; exit 2 ;;
esac

set -a; source .env; set +a
evidence_dir="docs/evidencia"
mkdir -p "$evidence_dir"
stamp="$(date -u +%Y%m%dT%H%M%SZ)"
report="$evidence_dir/caos-$replica_set-$stamp.md"
load_log="$(mktemp)"
killed=""

mongo_eval() {  # mongo_eval <servicio> <expresión>
    docker compose exec -T "$1" mongosh --quiet -u "$MONGO_ROOT_USER" -p "$MONGO_ROOT_PASSWORD" \
        --authenticationDatabase admin --eval "$2" 2>/dev/null | tail -n 1
}

restore() {
    if [[ -n "$killed" ]]; then
        docker compose start "$killed" >/dev/null 2>&1 || true
    fi
    rm -f "$load_log"
}
trap restore EXIT

echo "Iniciando carga a ${multiplier}x durante ${duration}s..."
uv run python scripts/load_test.py --rate-multiplier "$multiplier" --duration "$duration" \
    --label "caos-$replica_set" >"$load_log" 2>&1 &
load_pid=$!
sleep 30

primary=""
for member in "${members[@]}"; do
    primary="$(mongo_eval "$member" 'db.hello().primary' || true)"
    [[ "$primary" == shard* ]] && break
done
killed="${primary%%:*}"
if [[ -z "$killed" ]]; then
    echo "No se encontró el primario de $replica_set" >&2
    exit 1
fi
survivor="$(printf '%s\n' "${members[@]}" | grep -vx "$killed" | head -n 1)"

echo "Matando el primario $killed (SIGKILL)..."
kill_epoch="$(date +%s.%N)"
docker compose kill -s SIGKILL "$killed" >/dev/null
new_primary=""
while [[ -z "$new_primary" || "$new_primary" == "$primary" || "$new_primary" == "null" ]]; do
    sleep 0.5
    new_primary="$(mongo_eval "$survivor" 'db.hello().primary' || true)"
done
election_seconds="$(echo "$(date +%s.%N) - $kill_epoch" | bc)"
echo "Nuevo primario: $new_primary tras ${election_seconds}s"

sleep $(( duration > 90 ? 60 : 10 ))
echo "Reiniciando $killed..."
docker compose start "$killed" >/dev/null
rejoin_epoch="$(date +%s.%N)"
state=""
for _ in $(seq 1 120); do
    state="$(mongo_eval "$survivor" "rs.status().members.find(m => m.name.startsWith('$killed:')).stateStr" || true)"
    [[ "$state" == "SECONDARY" ]] && break
    sleep 1
done
rejoin_seconds="$(echo "$(date +%s.%N) - $rejoin_epoch" | bc)"
killed=""

load_status=0
wait "$load_pid" || load_status=$?
load_json="$(grep '^{' "$load_log" | tail -n 1 || true)"
if [[ -z "$load_json" ]]; then
    echo "La prueba de carga terminó sin reporte (código $load_status):" >&2
    tail -n 30 "$load_log" >&2
    exit 1
fi
load_report="$(grep '^Reporte:' "$load_log" | sed 's/^Reporte: //')"
field() { python3 -c "import json,sys; print(json.loads(sys.argv[1])$1)" "$load_json"; }

cat >"$report" <<EOF
# Prueba de caos en \`$replica_set\`

- Inicio (UTC): $stamp
- Carga: ${multiplier}x el caudal real durante ${duration} s, write concern \`w=majority, j=true\`.
- Falla inducida: \`docker compose kill -s SIGKILL\` sobre el primario a los 30 s.

| Métrica | Valor |
| --- | --- |
| Primario original | \`$primary\` |
| Nuevo primario elegido automáticamente | \`$new_primary\` |
| Tiempo hasta el nuevo primario (s) | $(printf '%.2f' "$election_seconds") |
| Estado del nodo reiniciado | \`$state\` (tras $(printf '%.1f' "$rejoin_seconds") s) |
| Eventos enviados | $(field "['events_sent']") |
| Conteo final (\`majority\`) | $(field "['final_majority_count']") |
| **Eventos perdidos** | **$(field "['lost_events']")** |
| **Duplicados** | **$(field "['duplicates']")** |
| Reintentos de lote | $(field "['retries']") |
| Latencia máxima de lote (ms) | $(field "['batch_latency_ms']['max']") |

Reporte completo de la carga: [$(basename "$load_report")]($(basename "$load_report"))
EOF
echo "Reporte: $report"
exit "$load_status"
