# ESP32-S3 MQTT 대시보드

라즈베리파이의 mosquitto 브로커를 구독해서 **ESP32-S3가 보내는 정보를 웹페이지에 실시간 표시**하는 프로젝트입니다.

```text
ESP32-S3 ──publish──▶ mosquitto (RPi :1883)
                          │ subscribe (paho-mqtt)
                          ▼
                   Flask 백엔드 (127.0.0.1:5000) ──SSE──▶ nginx (:8080) ──▶ 브라우저
                          │
                          ▼
                     SQLite (data/mqtt.db)
```

- 브라우저는 기본 `EventSource`(SSE)를 사용합니다. 외부 JS 라이브러리/CDN이 필요 없습니다.
- 숫자 토픽(`esp32-s3/temperature`, `esp32-s3/humidity` 등)은 **디바이스별 카드**로 묶여 단위와 함께 표시됩니다.
- JSON 페이로드는 **필드별 카드**로, 원본은 **메시지 기록 표**로 표시합니다.
- 브로커 연결 상태, 수신 건수, 활성 토픽, 마지막 수신 시각을 보여줍니다.
- 모든 메시지는 SQLite(`data/mqtt.db`)에 저장되어 재시작 후에도 최근 기록과 최신값이 유지됩니다.
- 온도/습도는 저장 기록을 시간 버킷으로 집계한 **추이 차트**(1시간/6시간/24시간, 15초 갱신, 마우스 오버 툴팁)로 표시됩니다.
- 설정하면 수신 데이터를 **Vercel 홈페이지(→Supabase)로 JSON 배치 전송**할 수 있습니다.

## 파일 구조

```text
~/Projects/mqtt/
├── app.py                      # Flask + paho-mqtt + SSE 백엔드
├── db.py                       # SQLite 저장/조회
├── exporter.py                 # Vercel 홈페이지로 JSON 배치 전송
├── simulate.py                 # ESP32-S3 없이 테스트하는 발행 스크립트
├── requirements.txt
├── .env                        # MQTT/대시보드 설정 (git 제외)
├── .env.example                # 설정 예시 (커밋됨)
├── data/                       # SQLite DB (git 제외)
├── templates/index.html
├── static/style.css
├── static/app.js
├── nginx/mqtt-dashboard.conf   # nginx 사이트 설정 (8080)
└── systemd/mqtt-dashboard.service
```

## 1. 설정

클론한 경우 먼저 `cp .env.example .env`로 설정 파일을 만듭니다.

`.env`를 열어 ESP32-S3가 실제로 발행하는 토픽에 맞게 `MQTT_TOPIC`을 바꾸세요.

```ini
MQTT_HOST=127.0.0.1
MQTT_PORT=1883
MQTT_TOPIC=esp32-s3/#       # 쉼표로 여러 개: esp32-s3/#,sim/#
MQTT_QOS=1
MQTT_IGNORE=*/relay2,*/relay/2   # 수신해도 화면/기록에서 제외할 토픽 패턴
MQTT_USERNAME=              # 브로커 인증 사용 시
MQTT_PASSWORD=
MAX_MESSAGES=300
DB_PATH=data/mqtt.db
DB_RETENTION_DAYS=0
```

- 토픽 필터는 MQTT 와일드카드를 지원합니다: `esp32-s3/#`(하위 전체), `esp32-s3/+/temperature`. 쉼표로 여러 개를 지정할 수 있습니다: `esp32-s3/#,sim/#`.
- `MQTT_IGNORE`에 fnmatch 글롭 패턴(쉼표 구분)을 넣으면 해당 토픽은 수신해도 화면/기록에 표시하지 않습니다. 기본값 `*/relay2,*/relay/2`는 릴레이 2번을 제외합니다.
- mosquitto에 인증을 설정했다면 `MQTT_USERNAME`/`MQTT_PASSWORD`를 채워야 합니다.
- 모든 수신 메시지는 SQLite(`DB_PATH`, 기본 `data/mqtt.db`)에 저장됩니다. `DB_RETENTION_DAYS`가 `0`이면 무제한 보관, `N`이면 백엔드 시작 시 N일 이전 데이터를 삭제합니다.

## 2. 로컬 실행 (개발/검증)

```bash
cd ~/Projects/mqtt
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt

# 터미널 A: 대시보드 백엔드
.venv/bin/python app.py

# 터미널 B: ESP32 없이 테스트 메시지 발행
.venv/bin/python simulate.py
```

브라우저에서 `http://127.0.0.1:5000` 접속 → 카드와 기록이 갱신되면 성공입니다.

- `simulate.py`는 기본 5초마다 `sim/esp32/sensor1/telemetry` 토픽으로 JSON을 발행합니다. 값은 실제 센서처럼 완만하게 변하는 random walk입니다. 실제 ESP32 토픽(`esp32/...`)과 겹치지 않도록 `sim/` 접두사를 붙였습니다.
- 다른 토픽으로 테스트: `python simulate.py --topic sim/esp32/device01/telemetry --interval 1`
- 대시보드는 기본적으로 `esp32-s3/#`만 구독합니다. 시뮬레이션 값을 함께 보려면 `.env`에 `MQTT_TOPIC=esp32-s3/#,sim/#`로 설정(또는 `#`)하고 백엔드를 재시작하세요.

### REST API

| 경로 | 설명 |
| --- | --- |
| `GET /events` | SSE 스트림 (브라우저용) |
| `GET /api/status` | 브로커 연결/설정/토픽 목록 |
| `GET /api/messages` | 최신 값과 최근 메시지 JSON |
| `GET /api/history` | 저장된 메시지 조회 (`topic`, `since`, `until`, `limit`, `offset`) |
| `GET /api/series` | 차트용 시계열 집계 (`topic`, `since`, `until`, `points`; avg/min/max) |
| `GET /healthz` | 헬스체크 |

### 저장된 데이터 조회

```bash
# 최근 50건
curl 'http://127.0.0.1:5000/api/history?limit=50'

# 특정 토픽
curl 'http://127.0.0.1:5000/api/history?topic=esp32-s3/temperature&limit=50'

# 기간 지정 (epoch 초 또는 ISO 8601)
curl 'http://127.0.0.1:5000/api/history?since=2026-12-02T00:00:00&until=2026-12-02T23:59:59'

# SQLite 직접 조회
sqlite3 data/mqtt.db "SELECT datetime(ts,'unixepoch','localtime'), topic, payload FROM messages ORDER BY id DESC LIMIT 20;"
```

### 온도/습도 추이 차트

- `/api/series`가 `topic`, `since`, `until`, `points`를 받아 시간 버킷별 `avg/min/max`를 반환하고, 프론트가 이를 SVG 라인 + min/max 밴드로 그립니다.
- 온도와 습도는 단위가 달라 **각각 별도 차트**로 표시하고 시간축만 공유합니다(이중 y축 사용 안 함).
- MQTT **retained** 메시지는 새 측정 기록(DB/차트/기록 표)으로 저장하지 않습니다(차트에 재시작 시각의 가짜 점 방지). 다만 릴레이 상태처럼 현재 상태를 나타내므로 **최신값 카드에는 반영**합니다.

### 홈페이지(Vercel/Supabase)로 전송

Pi가 수신 기록을 15초마다 배치로 묶어 JSON을 POST합니다. `.env`에 URL과 토큰을 넣어야 활성화됩니다.

```ini
MQTT_EXPORT_URL=https://homepage-dwkim.vercel.app/api/mqtt/ingest
MQTT_EXPORT_TOKEN=<shared-secret>
MQTT_EXPORT_INTERVAL=15
# MQTT_EXPORT_SOURCE=raspberrypi5
```

전송 형식:

```json
{
  "schema_version": 1,
  "source": "raspberrypi5",
  "sent_at": "2026-12-02T21:19:20+09:00",
  "messages": [
    {
      "device": "esp32-s3",
      "topic": "esp32-s3/temperature",
      "metric": "temperature",
      "kind": "measurement",
      "value": 25.4,
      "unit": "°C",
      "payload": "25.4",
      "recorded_at": "2026-12-02T21:19:12+09:00",
      "recorded_at_ms": 1796213952000
    }
  ]
}
```

- `kind: "state"`(릴레이 등)는 payload가 바뀔 때만 전송됩니다.
- 엔드포인트는 `Authorization: Bearer <MQTT_EXPORT_TOKEN>`을 검증해야 합니다.
- 전송 실패 시 메모리 큐에 보관(최대 5000건)하고 다음 주기에 재시도합니다.
- `/api/status`의 `export` 항목에서 활성화 여부와 대기 건수를 확인할 수 있습니다.

## 3. systemd 서비스 등록

```bash
sudo cp systemd/mqtt-dashboard.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now mqtt-dashboard
systemctl status mqtt-dashboard --no-pager
journalctl -u mqtt-dashboard -n 50 --no-pager
```

`ExecStart`는 `.venv` 안의 waitress를 사용합니다. 가상환경 경로나 사용자명이 다르면 서비스 파일을 수정하세요.

## 4. nginx 등록

```bash
sudo cp nginx/mqtt-dashboard.conf /etc/nginx/sites-available/
sudo ln -s /etc/nginx/sites-available/mqtt-dashboard.conf /etc/nginx/sites-enabled/
sudo nginx -t
sudo systemctl reload nginx
```

브라우저에서 `http://<라즈베리파이_IP>:8080` 접속.

> - 80 포트로 쓰고 싶으면 설정의 `listen 8080`을 `listen 80`으로 바꾸고, 기본 사이트와 `server_name`으로 구분하세요.
> - SSE가 동작하려면 `proxy_buffering off;`가 반드시 필요합니다(설정에 포함됨).
> - 외부에서 접속하려면 방화벽에서 8080을 열어야 합니다: `sudo ufw allow 8080/tcp`

## 5. 실제 ESP32-S3 데이터로 전환

대시보드는 시뮬레이터가 아니라 **브로커에 도착한 메시지를 그대로 표시**합니다. 따라서 실제 센서값을 보려면:

1. **시뮬레이터를 종료**합니다. (`simulate.py`가 켜져 있으면 가짜 값이 계속 섞입니다.)
2. ESP32-S3가 브로커에 실제로 발행하는지 확인합니다.

   ```bash
   mosquitto_sub -h 127.0.0.1 -t '#' -v
   ```

   ESP32가 켜져 있고 브로커 설정이 맞다면 몇 초 안에 토픽/페이로드가 찍힙니다.
3. 확인한 토픽을 `.env`의 `MQTT_TOPIC`에 반영합니다. (모르면 `#`로 두면 모든 토픽 수신)
4. 백엔드를 재시작합니다.

   ```bash
   sudo systemctl restart mqtt-dashboard   # systemd 사용 시
   ```

ESP32-S3가 **Pi의 mosquitto에 접속해 발행**하는 구조라면:

- mosquitto가 LAN 인터페이스에 리스닝해야 합니다. `/etc/mosquitto/conf.d/`에 예:

  ```conf
  listener 1883
  allow_anonymous true      # 테스트용. 운영에서는 password_file 사용
  ```

  ```bash
  sudo systemctl restart mosquitto
  sudo ss -tlnp | grep 1883     # 0.0.0.0:1883 또는 *:1883 확인
  ```

- ESP32 펌웨어의 브로커 주소는 Pi의 LAN IP(예: `192.168.45.28`), 포트 1883이어야 합니다.
- ESP32가 발행하는 토픽이 `.env`의 `MQTT_TOPIC` 필터에 걸리는지 확인하세요. (예: `MQTT_TOPIC=#`로 두면 모든 토픽 수신)

## 6. 문제 해결

| 증상 | 확인 |
| --- | --- |
| `:5000`은 되는데 LAN IP `:5000` 연결 거부 | 정상. 개발 서버는 기본 `127.0.0.1` 바인딩 → nginx의 `:8080` 사용, 또는 임시로 `DASHBOARD_HOST=0.0.0.0 .venv/bin/python app.py` |
| 페이지는 뜨는데 "연결 끊김" | `.env`의 `MQTT_HOST/PORT`, `systemctl status mosquitto` |
| 카드가 안 생김 | 토픽 필터 불일치. `mosquitto_sub -h localhost -t '#' -v`로 실제 토픽 확인 |
| 브라우저에서 실시간 갱신 안 됨 | nginx `proxy_buffering off`, 브라우저 개발자도구 Network에서 `/events` 상태 확인 |
| `address already in use` | 5000/8080 포트 충돌. `ss -tlnp \| grep -E '5000\|8080'` |
| 인증 오류 | mosquitto에 계정을 만들고 `.env`에 `MQTT_USERNAME/PASSWORD` 설정 |

## 참고

- 메시지는 SQLite(`data/mqtt.db`)에 저장됩니다. 백업하려면 `sqlite3 data/mqtt.db ".backup data/backup.db"`를 실행하거나 서비스를 멈추고 DB 파일을 복사하세요(WAL 모드라 `-wal`/`-shm` 파일도 함께 복사해야 합니다).
- `.env`는 `.gitignore`에 포함되어 있습니다. 인증 정보를 커밋하지 마세요.
