# syntax=docker/dockerfile:1.6
# Flink 1.20 + Kafka SQL connector (một jar fat, đã gồm kafka-clients). Chạy JobManager/TaskManager từ cùng image.
# --checksum: build dừng nếu jar tải về khác bản đã kiểm (SHA-1 khớp file .sha1 trên Maven Central).
FROM flink:1.20.1-scala_2.12-java17
ADD --chmod=644 --checksum=sha256:b860724fd97d7da0901bfc3859680442f4c1aa2b35ab944407558b393a1cf93e \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar \
    /opt/flink/lib/
