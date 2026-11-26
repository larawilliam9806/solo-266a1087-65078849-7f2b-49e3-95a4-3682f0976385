# 单机备份仓（Backup Store）

基于 FastAPI 的单机备份仓库。值班员上传数据库备份，拿到备份编号后可随时**流式取回原件**。
文件按定长切块，以 SHA-256 内容寻址，**相同块只存一份**；仓容量按**不同块的总字节数**计量，
放不下时按入仓顺序（FIFO）淘汰最早的备份。

## 核心语义

| 需求 | 实现 |
| --- | --- |
| 定长切块、相同块只存一份 | 每块按 SHA-256 命名，分片目录 `blocks/xx/yy/<digest>`；同一块无论出现在哪个备份、出现几次，只占一份空间 |
| 容量按不同块总字节数计 | `used_bytes = Σ 活块大小 + Σ 在途恢复钉住的孤儿块大小` |
| 放不下时从最早备份淘汰，腾够即停 | `_plan_eviction()` 按 FIFO 逐个加入淘汰集合，一旦投影容量满足就停止 |
| 入仓不等待在途恢复 | 恢复只对块加"钉住"计数，不参与阻塞；能腾够就立刻入仓 |
| 淘汰后拒绝新恢复，已开始的恢复读完 | 淘汰即从备份表删除（新恢复返回 404）；已打开的恢复持有 pin，块在恢复结束前不删除、仍占容量 |
| 空间不足/保存失败，旧备份全保留 | 容量不足返回 507，不动任何状态；落盘/清单失败回滚内存状态并清理暂存，已提交备份不受影响 |
| 重启后可取回未淘汰备份 | `manifest.json` 原子替换 + `.bak` 备份；启动时按清单对账块文件 |

### 在途恢复与容量

- 恢复开始时给涉及的每个块计数（pin）。
- 淘汰时，被 pin 住的块**不能释放**，FIFO 会继续淘汰更晚的备份，直到能腾够空间；
  若把所有可淘汰备份都算上仍不够，则本次上传返回 `507`，**一个旧备份都不会被删**。
- 备份被淘汰但其块仍被在途恢复钉住时，这些块成为"孤儿块"，留在磁盘上并继续计入容量；
  恢复结束（连接关闭/客户端断开）后才删除并释放容量。

## HTTP 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/backups?filename=<可选原名>` | 流式上传备份，返回 `201` 与备份信息（含 `id`、`sha256`、`new_distinct_bytes`、`evicted_backup_ids`） |
| `GET` | `/backups/{id}/download` | 流式取回原件，带 `Content-Length`、`X-Backup-Id`，有原名时带 `Content-Disposition` |
| `POST` | `/inspections` | 启动一轮巡检（默认核验完再返回，`?wait=false` 后台执行，可用 `GET /inspections/{id}` 轮询） |
| `GET` | `/inspections` | 列出巡检轮次 |
| `GET` | `/inspections/latest`、`/inspections/{id}`、`/inspections/{id}/report` | 最近一轮/指定轮次的巡检报告 |
| `GET` | `/backups` | 列出在仓备份（按入仓顺序） |
| `GET` | `/backups/{id}` | 查看单个备份元数据；不存在返回 `404` |
| `POST`/`GET` | `/backups/{id}/inspect` | 只巡检指定备份，返回其状态与坏块摘要 |
| `GET` | `/storage` | 容量与占用统计 |
| `GET` | `/health` | 健康检查（含统计），供容器健康探针使用 |

> 兼容别名：`/inspect`、`/scrub(s)`、`/verify`、`/check(s)`、`/audit(s)`、
> `/patrol(s)`、`/reports` 以及 `/api(/v1)/inspections...` 均可使用。

状态码：成功 `201`/`200`（异步启动且 `wait=false` 时返回 `202`）；备份不存在（含已淘汰）`404`；
巡检轮次不存在 `404 inspection_not_found`；
即使淘汰全部旧备份仍放不下时 `507 insufficient_storage`；落盘失败 `500 backup_save_failed`。

## 块巡检（坏块排查 / 异地副本判定）

值班员通过巡检确认哪些备份出现坏块、必须改用异地副本。一轮巡检（inspection round）的规则：

1. **按开始时的清单选块**：轮次启动瞬间快照在仓清单，只选取其中引用到的不同块；
   巡检期间新上传/淘汰不改变本轮的物理核验集合。
2. **长度 + SHA-256 双核对**：逐块比对文件实际长度与清单长度、实际 SHA-256 与摘要文件名；
   文件缺失同样判定为坏块（`reason` 分别为 `missing` / `size_mismatch` / `checksum_mismatch`）。
3. **同一块文件每轮只核验一次**：按内容摘要去重，备份内重复块、跨备份共享块都只物理核验一次。
4. **不阻塞入仓/轮换、不占容量**：巡检只读块文件、不加 restore pin、不改动任何容量记账，
   因此被淘汰的块照常删除并立即释放容量（`used_bytes` 不会因巡检虚高），上传与 FIFO 轮换照常进行。
5. **报告按生成时的在仓清单**：`GET /inspections/{id}` 每次按当前在仓备份动态生成，
   已淘汰的备份不再出现，巡检期间新入仓且仍在仓的备份会出现。
6. **新备份复用已核验结果**：巡检中新入仓（或之后入仓）的备份若引用本轮已核验、
   且**文件实例未变**的块，直接复用该结论。
7. **文件身份（incarnation）校验**：结论不只按摘要缓存。块文件一旦被替换、或回收删除后重建，
   即使 SHA-256 摘要相同，文件实例标识（代际计数 + inode/时间戳）也会变化，旧结论立即失效，
   生成报告时会对新实例重新核验，绝不沿用旧结果。

每份备份的三态结论（`status`，同时提供中文 `label`：`含坏块` / `块均完好` / `未检完`）：

| `status` | 中文标签 | 判定条件 |
| --- | --- | --- |
| `corrupt` | 含坏块 | 至少有一个当前实例上**已确认**的坏块（其它块未检完也仍判坏） |
| `intact` | 块均完好 | 该备份的全部块都有“当前实例 + 核验通过”的结论 |
| `incomplete` | 未检完 | 其余情况：轮次仍在跑、块不在开始清单中尚未核验、或旧结论因文件被替换/重建而失效 |

坏块摘要见每份备份的 `bad_blocks`（含 `digest`、`reason`、`expected_size`、`actual_size`、
`actual_sha256`、出现位置 `indexes` 等），同时提供 `bad_block_digests` 字符串列表、
`bad_block_map` 等便于直接断言的字段。

```bash
# 启动并同步得到报告（默认 wait=true）
curl -s -X POST http://localhost:8000/inspections | jq '.backups[] | {id,status,bad_block_digests}'

# 后台巡检 + 轮询
iid=$(curl -s -X POST 'http://localhost:8000/inspections?wait=false' | jq -r .id)
curl -s http://localhost:8000/inspections/$iid | jq .summary
```

## 配置（环境变量）

| 变量 | 默认值 | 含义 |
| --- | --- | --- |
| `BACKUP_DATA_DIR` | `/data` | 数据目录（块文件、暂存、清单） |
| `BACKUP_CAPACITY_BYTES` | `10737418240`（10 GiB） | 仓容量上限（字节） |
| `BACKUP_CHUNK_SIZE` | `1048576`（1 MiB） | 定长切块大小（字节） |

## 运行

### Docker Compose（推荐）

```bash
docker compose up -d --build
curl http://localhost:8000/health
```

数据保存在命名卷 `backup-data`（挂载到容器 `/data`）。调整容量/块大小改
`docker-compose.yml` 的 environment 后 `docker compose up -d` 即可。

### 本地

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

### 用法示例

```bash
# 上传，记录返回的 id
curl -s -X POST --data-binary @dump.sql "http://localhost:8000/backups?filename=dump.sql"

# 流式取回
curl -fOJ http://localhost:8000/backups/<id>/download
```

## 持久化与崩溃恢复

- 上传先写入 `tmp/` 暂存块，提交时 `rename` 进分片目录（同文件系统原子移动），
  再更新内存状态并 **fsync 落盘清单**，最后才删除无引用块。
- 清单先写临时文件再 `os.replace` 原子替换，并额外保留一份 `manifest.json.bak`。
- 启动时以清单为准对账：清单引用但文件缺失则启动报错（避免静默丢数据）；
  磁盘上无引用的游离块、残留暂存文件会被清理。

## 目录结构

```
app/
  config.py    # 环境变量配置
  storage.py   # 内容寻址块存储、FIFO 淘汰、在途恢复 pin、清单持久化
  main.py      # FastAPI 路由与流式响应
tests/         # 14 个测试：去重、淘汰、在途恢复、回滚、重启对账等
Dockerfile
docker-compose.yml
```

## 测试

```bash
pip install -r requirements-dev.txt
pytest -q
```
