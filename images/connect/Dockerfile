# syntax=docker/dockerfile:1

# The Changeport Kafka Connect image, for the Postgres CDC source
# (docs/cdc.md): Strimzi's Kafka image, which Strimzi also runs Kafka Connect
# from, plus two plugins in /opt/kafka/plugins/:
# - Debezium's Postgres connector, which reads a database's changes from its
#   write-ahead log over logical replication, and
# - Apicurio Registry's converter, which writes them as Avro with their
#   schemas in the customer's registry, with a resolver of our own that
#   limits how long it waits for the registry (registry-client).
# Debezium's gets a converter and two transforms of our own: a pair that keeps a
# NaN from stopping a source (numerics), and one that has a null written as null
# rather than as its column's default (nulls). Debezium itself has a patch of ours,
# which keeps the large values that Postgres does not send with an update
# (debezium).
# Build it with just connect-image.

# Strimzi 1.4.0 with Kafka 4.3.1, as images/kafka builds on, pinned by the
# digest of its multi-architecture index.
ARG STRIMZI_KAFKA_IMAGE=quay.io/strimzi/kafka:1.4.0-kafka-4.3.1@sha256:93441c9f6fd03e989490b19f3b2e1857d2155f442e89939df961a9f0dad55490

# Debezium 3.7 is built against Kafka 4.3.1, the version Strimzi runs here.
# The plugin archives come from Maven Central, checked against the SHA-256 of
# the archives whose SHA-1 Maven Central publishes.
ARG DEBEZIUM_VERSION=3.7.0.Final
ARG APICURIO_VERSION=3.3.3

# Its Java libraries are the same on every architecture, too.
FROM --platform=$BUILDPLATFORM ${STRIMZI_KAFKA_IMAGE} AS kafka

# Debezium's sources that our patch changes, from Maven Central as its plugin
# is, patched. A patch that does not apply to them fails the build.
FROM --platform=$BUILDPLATFORM alpine/git:2.52.0@sha256:4a0e72d49596a1f5d3701aeedafdadc5c0da4062be4657c7bdc4017387f591cc AS debezium
ARG DEBEZIUM_VERSION
ADD --checksum=sha256:661efd15669ff53ed40f10ff77c648a8bd774362670aebbdfc39df9bc14a6d64 \
    https://repo1.maven.org/maven2/io/debezium/debezium-connector-common/${DEBEZIUM_VERSION}/debezium-connector-common-${DEBEZIUM_VERSION}-sources.jar \
    /archives/common.jar
ADD --checksum=sha256:3fa2513019a8732aa8c2156b3c36a95cecd2bbd11657d051ee8835a4a6609855 \
    https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/${DEBEZIUM_VERSION}/debezium-connector-postgres-${DEBEZIUM_VERSION}-sources.jar \
    /archives/postgres.jar
COPY debezium/unavailable-values.patch /
RUN mkdir /debezium && unzip -qo /archives/common.jar -d /debezium && unzip -qo /archives/postgres.jar -d /debezium \
    && git -C /debezium apply /unavailable-values.patch \
    && sed -n 's|^+++ b/||p' /unavailable-values.patch | while read -r file; do \
        install -D "/debezium/$file" "/src/$file" || exit 1; \
    done

# The archives are the same on every architecture, so they are unpacked once
# on the build machine's own platform.
FROM --platform=$BUILDPLATFORM eclipse-temurin:21-jdk@sha256:23cc5734ff46e776f51ce66eb9ee08444fd47caabec0a95b7eb6e94be2d3696d AS plugins
ARG DEBEZIUM_VERSION
ARG APICURIO_VERSION
ADD --checksum=sha256:660673cbabd2f269da21409208ebd0f0d9977bd92e824fc9daa272f240e88e51 \
    https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/${DEBEZIUM_VERSION}/debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz \
    /archives/debezium.tar.gz
ADD --checksum=sha256:1c28bb0fc4e737f56bba389a936535565607d89502458d5f28bbe4c02ac4bb3a \
    https://repo1.maven.org/maven2/io/apicurio/apicurio-registry-distro-connect-converter/${APICURIO_VERSION}/apicurio-registry-distro-connect-converter-${APICURIO_VERSION}.tar.gz \
    /archives/apicurio.tar.gz
# Each plugin gets a directory of its own, which Kafka Connect loads in
# isolation: the converter brings libraries that Debezium and Kafka bring in
# other versions.
RUN mkdir -p /plugins/debezium-connector-postgres /plugins/apicurio-converter \
    && tar -xzf /archives/debezium.tar.gz -C /plugins/debezium-connector-postgres --strip-components=1 \
    && tar -xzf /archives/apicurio.tar.gz -C /plugins/apicurio-converter \
    && test -f "/plugins/debezium-connector-postgres/debezium-connector-postgres-${DEBEZIUM_VERSION}.jar" \
    && test -f "/plugins/apicurio-converter/apicurio-registry-utils-converter-${APICURIO_VERSION}.jar"
COPY registry-client /src/registry-client
RUN javac -Werror -Xlint:all,-processing,-classfile -cp "/plugins/apicurio-converter/*" -d /classes \
        /src/registry-client/io/changeport/connect/TimedSchemaResolver.java \
    && jar --create --file /plugins/apicurio-converter/changeport-registry-client.jar -C /classes .
# In the connector's own plugin, whose classes it works with. Kafka Connect's
# API is not among them, as the worker brings it.
COPY --from=kafka /opt/kafka/libs /kafka-libs
# Replaces the patched classes in Debezium's own archives.
COPY --from=debezium /src /src/debezium
RUN javac -proc:none -nowarn -cp "/plugins/debezium-connector-postgres/*:/kafka-libs/*" -d /debezium-classes $(find /src/debezium -name "*.java") \
    && jar --update --file "/plugins/debezium-connector-postgres/debezium-connector-common-${DEBEZIUM_VERSION}.jar" -C /debezium-classes io/debezium/pipeline \
    && jar --update --file "/plugins/debezium-connector-postgres/debezium-connector-postgres-${DEBEZIUM_VERSION}.jar" -C /debezium-classes io/debezium/connector
COPY numerics /src/numerics
RUN javac -proc:none -Werror -Xlint:all,-classfile -cp "/plugins/debezium-connector-postgres/*:/kafka-libs/*" -d /numerics-classes \
        /src/numerics/io/changeport/connect/*.java \
    && cp -R /src/numerics/META-INF /numerics-classes/ \
    && jar --create --file /plugins/debezium-connector-postgres/changeport-numerics.jar -C /numerics-classes .
COPY nulls /src/nulls
RUN javac -proc:none -Werror -Xlint:all,-classfile -cp "/kafka-libs/*" -d /nulls-classes \
        /src/nulls/io/changeport/connect/*.java \
    && cp -R /src/nulls/META-INF /nulls-classes/ \
    && jar --create --file /plugins/debezium-connector-postgres/changeport-nulls.jar -C /nulls-classes .

# No RUN instructions below this line, so building for another architecture
# needs no emulation.
FROM ${STRIMZI_KAFKA_IMAGE}
ARG DEBEZIUM_VERSION
ARG APICURIO_VERSION
LABEL org.opencontainers.image.title="Changeport Kafka Connect" \
      org.opencontainers.image.source="https://github.com/ReneP92/changeport" \
      io.changeport.debezium.version="${DEBEZIUM_VERSION}" \
      io.changeport.apicurio.version="${APICURIO_VERSION}"
COPY --from=plugins /plugins/ /opt/kafka/plugins/
