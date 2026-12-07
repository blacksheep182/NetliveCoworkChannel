# Channel 专用 openGauss 实例

本 Compose 使用现场已有的 `opengauss:7.0.0-amd64` 镜像。容器上限为 2 核 CPU 和 4 GiB 内存，初始允许 30 个数据库连接。数据保存在本 Compose 项目的 `db-data` 卷。数据库在专用 Docker 内网提供 `channel-db:5432`，使用 SHA-256 进行网络认证，并配置 SHA-256 存储新设置的密码。

在 `compose.yml` 所在目录运行以下命令。初次部署时生成独立管理员密码，后续启动复用 `channel-db.env`。

```bash
umask 077
if [ ! -e channel-db.env ]; then
  db_random=$(openssl rand -hex 12) &&
    printf 'GS_PASSWORD=ChN1-%s\n' "$db_random" > channel-db.env
fi
docker compose config --quiet && docker compose up -d --wait
docker compose ps channel-db
```

看到 `healthy` 后，为 Java Channel 创建业务数据库 `cowork_channel` 和普通账号 `channel_app`。管理员连接业务数据库，执行 `GRANT USAGE, CREATE ON SCHEMA public TO channel_app`。Java Channel 通过 `netlivecowork-channel-db-net` 网络连接 `channel-db:5432`，首次启动在该 schema 创建业务表。
