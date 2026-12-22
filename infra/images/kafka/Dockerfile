FROM apache/kafka:4.4.0@sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f

USER root

# Refresh the pinned Alpine base's OS packages, then replace vulnerable Kafka
# transitive compression libraries with checksum-verified Maven artifacts.
RUN apk update && apk upgrade --no-cache
RUN set -eux; \
    wget -q -O /tmp/lz4-java-1.11.4.jar https://repo.maven.apache.org/maven2/at/yawk/lz4/lz4-java/1.11.4/lz4-java-1.11.4.jar; \
    echo '58c8e0b813960d2a248e050c353baea73139b48a2ffc55382d42c69707e17325  /tmp/lz4-java-1.11.4.jar' | sha256sum -c -; \
    wget -q -O /tmp/snappy-java-1.1.10.12.jar https://repo.maven.apache.org/maven2/org/xerial/snappy/snappy-java/1.1.10.12/snappy-java-1.1.10.12.jar; \
    echo '1c03ce77b3f2e926c25a952612e372404d80bc88c6c8052bede964804fabd732  /tmp/snappy-java-1.1.10.12.jar' | sha256sum -c -; \
    rm /opt/kafka/libs/lz4-java-1.11.2.jar /opt/kafka/libs/snappy-java-1.1.10.7.jar; \
    cp /tmp/lz4-java-1.11.4.jar /opt/kafka/libs/; \
    cp /tmp/snappy-java-1.1.10.12.jar /opt/kafka/libs/; \
    rm /tmp/lz4-java-1.11.4.jar /tmp/snappy-java-1.1.10.12.jar

USER appuser
