FROM maven:3.10.2-eclipse-temurin-21-noble AS build
WORKDIR /build

COPY pom.xml application-example.yml application-connector-example.yml ./
COPY channel-contract/ channel-contract/
COPY channel-infra/ channel-infra/
COPY channel-l1/ channel-l1/
COPY channel-l2/ channel-l2/
COPY channel-l3/ channel-l3/
COPY channel-app/ channel-app/
RUN mvn --batch-mode --no-transfer-progress clean package

FROM eclipse-temurin:21-jre-noble
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 channel \
    && useradd --uid 10001 --gid channel --no-create-home channel \
    && install -d -o channel -g channel /data

WORKDIR /app
COPY --from=build /build/channel-app/target/channel-app-*.jar /app/channel.jar

ENV SERVER_ADDRESS=0.0.0.0 \
    CHANNEL_DATA_FILE=/data/channel.db
EXPOSE 17927
USER 10001:10001
CMD ["java", "-jar", "/app/channel.jar"]
