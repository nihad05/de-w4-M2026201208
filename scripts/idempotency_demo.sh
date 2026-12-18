#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
DAY="${1:-2026-11-03}"
DB=data/warehouse.db
count() { sqlite3 "$DB" "SELECT COUNT(*) FROM gold_sensor_daily" 2>/dev/null || echo 0; }

echo "\$ whoami";  whoami
echo "\$ date";    date
echo "Tələbə ID: M2026201208   (API: python mock_api_w4.py 2026201208)"
echo
echo "COUNT(*) əvvəl: $(count)"
for run in 1 2; do
  echo
  echo "=== run $run: python -m src.pipeline --date $DAY ==="
  .venv/bin/python -m src.pipeline --date "$DAY" | grep -E "RETRY|EXTRACT_DONE|LOAD_DONE"
  echo "COUNT(*) run $run-dən sonra: $(count)"
done
echo
sqlite3 -header -column "$DB" "SELECT sensor, day, city, avg_temp_c, max_pm25, hours_pm25_over_35, loaded_at FROM gold_sensor_daily WHERE day='$DAY'"
