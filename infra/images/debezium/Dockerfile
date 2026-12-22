FROM quay.io/debezium/connect:3.8.0.Final@sha256:fd1f0fec34583ad359bd4bc1ce0e03e736397e4b83a36df3c8cbf56a4467fbdf

USER root
RUN dnf upgrade -y --refresh && dnf clean all

COPY SHA256SUMS /tmp/netty/SHA256SUMS
RUN set -eu; \
    cd /tmp/netty; \
    while read -r checksum file; do \
      artifact=${file%-4.1.142.Final*}; \
      curl -fsSL "https://repo.maven.apache.org/maven2/io/netty/${artifact}/4.1.142.Final/${file}" -o "$file"; \
    done < SHA256SUMS; \
    sha256sum -c SHA256SUMS; \
    for dir in /kafka/external_libs/apicurio /kafka/connect/debezium-connector-oracle; do \
      for old in "$dir"/netty-*.jar; do \
        [ -f "$old" ] || continue; \
        filename=${old##*/}; \
        artifact=${filename%%-4.1.*}; \
        suffix=${filename#*Final}; \
        replacement="${artifact}-4.1.142.Final${suffix}"; \
        cp "/tmp/netty/$replacement" "$dir/$replacement"; \
        rm "$old"; \
      done; \
    done; \
    rm -rf /tmp/netty

COPY COMPRESSION_SHA256SUMS /tmp/compression/SHA256SUMS
RUN set -eu; \
    cd /tmp/compression; \
    while read -r checksum file; do \
      case "$file" in \
        lz4-java-*) group=at/yawk/lz4; artifact=lz4-java; version=1.11.4 ;; \
        snappy-java-*) group=org/xerial/snappy; artifact=snappy-java; version=1.1.10.12 ;; \
        *) echo "Unsupported compression artifact: $file" >&2; exit 1 ;; \
      esac; \
      curl -fsSL "https://repo.maven.apache.org/maven2/${group}/${artifact}/${version}/${file}" -o "$file"; \
    done < SHA256SUMS; \
    sha256sum -c SHA256SUMS; \
    for old in $(find /kafka -type f \( -name 'lz4-java-*.jar' -o -name 'snappy-java-*.jar' \)); do \
      filename=${old##*/}; \
      case "$filename" in \
        lz4-java-*) replacement=lz4-java-1.11.4.jar ;; \
        snappy-java-*) replacement=snappy-java-1.1.10.12.jar ;; \
      esac; \
      cp "/tmp/compression/$replacement" "${old%/*}/$replacement"; \
      rm "$old"; \
    done; \
    rm -rf /tmp/compression

USER kafka
