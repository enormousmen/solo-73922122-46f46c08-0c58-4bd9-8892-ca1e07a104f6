# 边缘镜像缓存节点

断网前在边缘节点预取容器镜像的缓存页。Flask 提供网页与 JSON API，镜像清单、
各层摘要与大小都内置在仓库中；缓存目录与配额由 Docker Compose 挂载与注入。

## 功能对照

| 需求 | 实现 |
| --- | --- |
| 内置多镜像清单，列出各层摘要和大小 | `catalog/catalog.yaml`，由 `scripts/generate_catalog.py` 生成；9 个层、6 个镜像，层被多个镜像共用 |
| 网页发起 / 取消拉取 | `POST /api/pulls`、`POST /api/pulls/<id>/cancel`，页面按钮 |
| 标记哪些齐备镜像要保留 | `POST /api/images/<name>/retain`；只能保留已齐备镜像，保留状态持久化到 `pins.json` |
| 层复制写入部分数据后暂停，再手动放行 | `POST /api/layers/<digest>/pause`（可带 `after_bytes`）、`/resume` |
| 受理前为整份镜像留足空间 | 拉取受理时一次性预留该镜像尚未缓存的层 |
| 完整层与在途预留按摘要只计一次 | 账本以 digest 为单位：`accounted = 完整层 + 在途预留` |
| 合计不得超过磁盘配额 | 允许条件为 `accounted + 新增预留 <= quota` |
| 只回收保留镜像与在途拉取都用不到的层 | 回收候选 = 完整层 − 保留镜像层 − 在途工单层 − 本次拉取层 |
| 空闲 + 可回收仍不够则拒绝，保留原缓存 | 先规划回收；不足则返回 507 且不做任何回收 |
| 多单共用一层只复制一次 | `LayerJob` 以 digest 唯一，引用计数归零才停 |
| 取消一单，其余照常 | 取消只释放本单引用；仍有引用的层继续复制 |
| 复制中的层失去最后一单时停写并清临时文件才释放空间 | 停写 → 删除 `.part` → 释放预留 |
| 网页显示磁盘占用与当前齐备镜像 | 顶部配额条、完整层/在途/余量、齐备镜像列表 |
| 网页换盘入口，两个独立卷模拟旧盘与空替换盘 | 「缓存盘」面板；`POST /api/disk/swap`；`cache-disk-old` / `cache-disk-new` 两个命名卷 |
| 临时层与控制状态留在工作卷 | 临时分片在 `cache-work:/data/tmp`，`pins.json` 与 `cache_disk.json` 也在 `/data` |
| 切换生效时已有完整层全部在新盘可用 | 先复制并校验全部完整层，再持久化切换；切换后旧盘才可卸载 |
| 搬迁期间暂缓新拉取，页面仍可查工单 | 换盘中 `request_pull` 返回 409；`/api/state` 照常返回工单与进度 |
| 有层暂停时也能换盘 | 暂停层保留原字节进度；运行中的复制在块边界挂起，换盘后继续写新盘 |
| 此后完成的层只落新盘 | 切换时更新在途复制的落盘路径，`.part` 仍留在工作卷 |
| 卸下旧盘后重启恢复齐备镜像与保留标记 | 控制记录指向新盘；`pins.json` 在工作卷，重启按新盘恢复 |
| 复制或切换失败继续用旧盘、工单可续 | 切换前失败不写控制记录；旧盘缓存与工单保持不变，可重试或继续 |
| Docker Compose 启动 | `docker-compose.yml` + `Dockerfile` |

## 运行

### Docker Compose（推荐）

```bash
docker compose up --build
# 打开 http://localhost:8080
```

配额默认 64 MiB，可用环境变量调整：

```bash
CACHE_QUOTA_BYTES=96MiB CACHE_PORT=9000 docker compose up --build
```

缓存盘由两个独立命名卷建模：

- `cache-disk-old` 挂到 `/cache-old`，初始的完整层放在这里；
- `cache-disk-new` 挂到 `/cache-new`，作为空的替换盘；
- `cache-work` 挂到 `/data`，放临时层分片、`pins.json` 和换盘控制记录
  `cache_disk.json`。

页面上点「换盘到替换盘」（或 `POST /api/disk/swap`）后，先把旧盘所有完整层
复制到新盘并逐个校验大小，再持久化切换。成功后页面显示旧盘「可卸载」；此时
可移除 `cache-disk-old` 挂载并重启，缓存从新盘恢复。复制或切换失败时仍使用
旧盘，缓存与工单不受影响。

有层暂停时也可以换盘：暂停层的字节进度保留在工作卷的 `.part` 中，放行后
接着原字节位置续拉，完成文件只写到新盘。

卸载旧盘：从 `docker-compose.yml` 删掉 `cache-disk-old` 挂载与卷后
`docker compose up -d`，不要删除 `cache-work` 或 `cache-disk-new`。

注意：临时 `.part` 在工作卷，而完整层在缓存盘，两者是不同文件系统；发布层时
先在同盘暂存再改名，跨卷/跨盘时也能原子落盘。

### 本地直接运行

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
CACHE_QUOTA_BYTES=64MiB CACHE_DATA_DIR=./data .venv/bin/python -m app.main
# 打开 http://localhost:8080
```

本地未设置盘目录时，使用 `<data>/cache-old` 与 `<data>/cache-new` 两个目录，
效果与 Compose 的两个卷相同。

## 配置项

| 环境变量 | 默认 | 说明 |
| --- | --- | --- |
| `CACHE_QUOTA_BYTES` | 无（不限） | 完整层 + 在途预留的上限 |
| `CACHE_DATA_DIR` | `data` | 工作卷：临时层、pins 和换盘控制状态 |
| `CACHE_OLD_DISK_DIR` | `<data>/cache-old` | 旧缓存盘挂载点；完整层在 `<dir>/layers` |
| `CACHE_NEW_DISK_DIR` | `<data>/cache-new` | 替换缓存盘挂载点；完整层在 `<dir>/layers` |
| `CACHE_CATALOG` | `catalog/catalog.yaml` | 清单路径 |
| `COPY_CHUNK_BYTES` | `256KiB` | 每块读写大小，也是暂停/取消的响应粒度 |
| `COPY_DELAY_MS` | `50` | 每块之间的延时，便于在网页上观察/暂停 |
| `MAX_ORDERS` | `30` | 接口返回的工单上限 |

## 接口

- `GET /api/state` — 配额、镜像、层、工单、事件快照
- `GET /api/health`
- `POST /api/pulls` `{"image": "gateway:1.4"}`
- `POST /api/pulls/<order_id>/cancel`
- `POST /api/layers/<digest>/pause` `{"after_bytes": 1048576}`（省略则写完当前块后暂停）
- `POST /api/layers/<digest>/resume`
- `POST /api/images/<name>/retain` `{"retain": true}`
- `POST /api/disk/swap` — 启动换盘，返回 202 与换盘记录
- `GET /api/disk` — 当前用盘、替换盘、可卸载盘与换盘结果

状态码：`404` 未知对象，`409` 状态冲突，`507` 配额不足（响应含
`required_bytes` / `free_bytes` / `reclaimable_bytes` / `shortfall_bytes`）。
换盘进行中新的拉取返回 `409`；已在替换盘上或没有旧盘可换时再次换盘也返回
`409`。

## 目录

```
app/            Flask 应用、缓存引擎、前端
catalog/        生成的清单与层源文件（摘要即其真实 sha256）
scripts/        清单生成脚本
tests/          pytest 行为测试
```

重新生成清单（会重写层源文件与摘要）：

```bash
python -m scripts.generate_catalog
```
