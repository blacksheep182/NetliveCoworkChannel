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

FROM node:22-bookworm-slim AS sidecar
ARG SKIP_SIDECAR_NPM_INSTALL=false
WORKDIR /sidecar
COPY bridge-runtime-sidecar/ ./
# 若本地已预先安装好 node_modules/@wecode/bridge-runtime-sdk（离线构建场景）则直接复用，
# 若显式传入 SKIP_SIDECAR_NPM_INSTALL=true 则跳过安装（由目标环境叠加或挂载 node_modules），
# 否则在镜像构建阶段通过 .npmrc 配置的内网二方仓自动安装。
RUN if [ "$SKIP_SIDECAR_NPM_INSTALL" != "true" ] && [ ! -d node_modules/@wecode/bridge-runtime-sdk ]; then \
      npm install --omit=dev --no-audit --no-fund; \
    fi

FROM eclipse-temurin:21-jre-noble
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 channel \
    && useradd --uid 10001 --gid channel --no-create-home channel \
    && install -d -o channel -g channel /data

WORKDIR /app
COPY --from=sidecar /usr/local/bin/node /usr/local/bin/node
COPY --from=sidecar --chown=channel:channel /sidecar /app/bridge-runtime-sidecar
COPY --from=build /build/channel-app/target/channel-app-*.jar /app/channel.jar

ENV SERVER_ADDRESS=0.0.0.0 \
    CHANNEL_DATA_FILE=/data/channel.db \
    CHANNEL_WELINK_SIDECAR_SCRIPT=/app/bridge-runtime-sidecar/sidecar.mjs \
    CHANNEL_WELINK_ENV=prod \
    CHANNEL_WELINK_CHANNEL="NetLIVE Cowork"
EXPOSE 17927
USER 10001:10001
CMD ["java", "-jar", "/app/channel.jar"]
