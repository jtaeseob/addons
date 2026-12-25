#!/usr/bin/with-contenv bash
# 처음 한 번만: 기존 Matter Hub의 연결 정보(페어링)를 복사한다. 원본은 읽기만 한다.
OLD=/addon_configs/491eb00d_hamh/data
[ -d "$OLD" ] || OLD=/app_configs/491eb00d_hamh/data
if [ ! -e /config/data ]; then
  if [ -d "$OLD" ]; then
    rm -rf /config/data.tmp
    if cp -a "$OLD" /config/data.tmp && mv /config/data.tmp /config/data; then
      echo "[migrate] copied $(find /config/data -type f | wc -l) files from the previous Matter Hub"
    else
      echo "[migrate] copy failed, not starting" >&2
      exit 1
    fi
  else
    echo "[migrate] $OLD not found, not starting (would create a new unpaired bridge)" >&2
    exit 1
  fi
fi
exec /docker-entrypoint.sh
