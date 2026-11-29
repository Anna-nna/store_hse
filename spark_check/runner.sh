#!/usr/bin/env bash
# Обёртка: запускает оркестратор run_check.sh по списку дат.
# Работает и внутри контейнера ubuntu-vm (как в задании:
#   docker exec ubuntu-vm bash -c 'bash /home/student/study/store_hse/spark_check/runner.sh'),
# и с хоста, где есть docker (тогда сам заходит в контейнер ubuntu-vm).
#
# Использование:
#   bash runner.sh                     # два прогона: 2026-03-05, затем 2026-03-06
#   bash runner.sh 2026-03-05 [2026-03-06 ...]   # прогоны по указанным датам по порядку
#
# Каждая дата - отдельный полный запуск пайплайна (raw -> staging -> intermediate -> marts).
# Лог общий: checks.log (записи различаются по run_id и load_date).

DATES=("$@")
if [[ ${#DATES[@]} -eq 0 ]]; then
  DATES=(2026-03-05 2026-03-06)
fi

CHECK_DIR="/home/student/study/store_hse/spark_check"
LOG="$CHECK_DIR/checks.log"

run_pipeline() {
  local cmd="cd $CHECK_DIR && bash run_check.sh --load-date $1 --log-file $LOG"
  if command -v spark-submit >/dev/null 2>&1; then
    bash -c "$cmd"                      # уже внутри контейнера со Spark
  else
    docker exec ubuntu-vm bash -c "$cmd"  # запуск с хоста
  fi
}

FAILED_DATES=()
for LOAD_DATE in "${DATES[@]}"; do
  echo "=== RUNNER: запуск пайплайна за $LOAD_DATE ==="
  if run_pipeline "$LOAD_DATE"; then
    echo "=== RUNNER: $LOAD_DATE - все проверки пройдены ==="
  else
    echo "=== RUNNER: $LOAD_DATE - есть FAIL, см. checks.log ==="
    FAILED_DATES+=("$LOAD_DATE")
  fi
done

if [[ ${#FAILED_DATES[@]} -eq 0 ]]; then
  echo "RUNNER FINISHED: все прогоны (${DATES[*]}) успешно завершены"
  exit 0
else
  echo "RUNNER FINISHED: проблемные прогоны: ${FAILED_DATES[*]}"
  exit 1
fi
