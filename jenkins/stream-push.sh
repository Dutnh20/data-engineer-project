#!/usr/bin/env bash
# Deploy và smoke test job streaming push clickstream -> Feast (T56, R36). Job chạy trên Docker của máy, cùng mạng với Kafka
# và feast-server của Compose, như lúc kiểm T20.
#   stream-push.sh deploy <image>   thay container edai-stream-push bằng image này, đợi query Spark khởi động
#   stream-push.sh smoke            gửi sự kiện cho một khách chưa có dữ liệu; online phải đúng trong 150 s (SLA T20: 2 phút)
# Env (deploy): AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY của user MinIO stream-push (chỉ bucket silver, nơi có checkpoint).
set -euo pipefail
NAME=edai-stream-push NETWORK=edai-synthetic_default KAFKA=edai-synthetic-kafka-1 FEAST=edai-synthetic-feast-server-1

deploy() {
  if [[ -n $(docker ps --filter label=com.docker.compose.project=edai-synthetic \
       --filter label=com.docker.compose.service=stream-online -q) ||
        -n $(docker ps --filter label=com.docker.compose.project=edai-synthetic \
       --filter label=com.docker.compose.service=stream-offline -q) ]]; then
    echo "Split writers active. Refusing combined deploy."
    return 1
  fi
  # Service stream-push của Compose (chạy tay) dùng cùng checkpoint: hai query trên một checkpoint làm hỏng nó.
  docker stop edai-synthetic-stream-push-1 >/dev/null 2>&1 || true
  docker rm -f "$NAME" >/dev/null 2>&1 || true
  # Bị dừng (docker stop, tắt Docker) thì thoát mã 0: on-failure coi mã 143 là lỗi và tự bật lại job ở lần mở Docker sau.
  docker run -d --name "$NAME" --network "$NETWORK" --restart on-failure:5 --memory 2g --label "edai.image=$1" \
    -e S3_ENDPOINT_URL=http://minio:9000 -e KAFKA_BOOTSTRAP_SERVERS=kafka:9092 -e FEAST_FEATURE_SERVER_URL=http://feast-server:6566 \
    -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_EC2_METADATA_DISABLED=true -e TZ=UTC \
    --entrypoint bash "$1" -c 'trap "kill \$!; wait \$!; exit 0" TERM; "$@" & wait $!' -- \
    /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6 --conf spark.jars.ivy=/tmp/.ivy2 \
    /opt/app/spark_jobs/stream_features_push.py >/dev/null
  for _ in $(seq 60); do
    # grep -q dừng sớm; trong pipe với pipefail, docker logs bị SIGPIPE làm cả lệnh báo sai, nên đọc qua <(...)
    # Job in query_id khi query đã chạy; batch thì chỉ có khi Kafka có sự kiện mới (smoke kiểm phần đó).
    if grep -q '"query_id"' <(docker logs "$NAME" 2>&1); then echo "$NAME chạy $1"; return; fi
    [[ $(docker inspect -f '{{.RestartCount}}' "$NAME") == 0 ]] || break # job lỗi và đã bị khởi động lại
    sleep 5
  done
  docker logs --tail 30 "$NAME" 2>&1
  # Bị khởi động lại thì 30 dòng cuối chỉ là lúc khởi động lần sau: in thêm dòng lỗi của mọi lần chạy.
  grep -E '(Exception|Error)(:|$)|Traceback' <(docker logs "$NAME" 2>&1) | tail -20 || true
  echo "$NAME không khởi động được query"
  return 1
}

event() { # event_id, customer_id, product_id, event_type, event_ts
  printf '{"event_id":"%s","schema_version":1,"session_id":"smoke","customer_id":%s,"product_id":%s,"order_id":null,' "$1" "$2" "$3"
  printf '"event_type":"%s","page_type":"product","event_ts":"%s","device_type":"web"}\n' "$4" "$5"
}

smoke() {
  local customer=$((900000000 + RANDOM)) run now got want
  run=$(date -u +%s) now=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  # 3 view (một view gửi hai lần cùng event_id, chỉ được tính một) + 1 cart, trên 3 sản phẩm.
  {
    event "smoke-$run-1" "$customer" 1 view "$now"
    event "smoke-$run-1" "$customer" 1 view "$now"
    event "smoke-$run-2" "$customer" 2 view "$now"
    event "smoke-$run-3" "$customer" 3 view "$now"
    event "smoke-$run-4" "$customer" 3 cart "$now"
  } | docker exec -i "$KAFKA" /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic edai.clickstream
  want='{"views_1h": 3, "add_to_cart_1h": 1, "checkouts_1h": 0, "distinct_products_1h": 3}'
  echo "khách $customer: đã gửi 5 sự kiện lúc $now, chờ online = $want"
  for i in $(seq 30); do
    sleep 5
    got=$(docker exec -i "$FEAST" python - "$customer" <<'PY'
import json, sys, urllib.request
names = ["views_1h", "add_to_cart_1h", "checkouts_1h", "distinct_products_1h"]
body = {"features": [f"customer_clickstream_live:{n}" for n in names], "entities": {"customer_id": [int(sys.argv[1])]}}
request = urllib.request.Request("http://localhost:6566/get-online-features", json.dumps(body).encode(),
                                 {"Content-Type": "application/json"})
reply = json.load(urllib.request.urlopen(request, timeout=10))
values = dict(zip(reply["metadata"]["feature_names"], (r["values"][0] for r in reply["results"])))
print(json.dumps({n: values.get(n) for n in names}))
PY
)
    if [[ $got == "$want" ]]; then echo "online đúng sau $((i * 5)) s: $got"; return; fi
  done
  echo "online chưa đúng sau 150 s: $got"
  return 1
}

"$@"
