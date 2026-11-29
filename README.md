# 采样库 WAL 回收台

SQLite 使用 WAL 日志模式。只要有一个报表页把读事务保持打开，SQLite
就无法截断该事务之后写入的 WAL 帧，WAL 文件会一直占着磁盘。这个本地 Flask
页面给值班员提供两件事：

1. 录入 / 补正设备读数，打开可翻页的读数报表；
2. 把指定报表的读快照迁出到独立 SQLite 文件，释放它固定的读事务，
   然后再尝试截断 WAL，并把结果展示在页面上。

## 快速启动

```bash
docker compose up --build
# 打开 http://localhost:8080
```

`docker-compose.yml` 使用具名卷 `wal-data` 保存主库与迁出快照；
默认会灌入一批演示设备与读数，方便直接操作。

不装 Docker 也可以直接跑：

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
WALRECLAIM_DB=$PWD/data/walreclaim.sqlite python -m walreclaim
```

## 页面与操作

| 路径 | 作用 |
| --- | --- |
| `GET /` | 台账：WAL 大小、固定读事务数、录入表单、打开报表、最近读数与补正入口 |
| `POST /readings` | 录入读数（独立短事务） |
| `GET/POST /readings/<id>/correct` | 补正读数（独立短事务） |
| `POST /reports` | 打开报表：固定一个读事务，`scope=all` 或 `eq:<id>` |
| `GET /report/<token>?page=N` | 分页查看报表；迁出后同一链接继续翻页 |
| `POST /report/<token>/migrate` | 迁出该报表的读快照并尝试截断 WAL |
| `POST /report/<token>/close` | 直接关闭报表，释放读事务 |
| `GET /report/<token>/snapshot` | 下载迁出的快照 `.sqlite` |
| `GET /maintenance` | WAL 维护页：截断、重试、查看固定事务、压测 WAL 增长、恢复演练入口 |
| `POST /maintenance/checkpoint` | 手动执行 `PRAGMA wal_checkpoint(TRUNCATE)` |
| `GET/POST /maintenance/drill` | 恢复演练：上传主库 + WAL，或查看最近的演练 |
| `GET /maintenance/drill/<id>?frame=N` | 按帧号列出提交点；带上 `frame` 时回放到该提交点并预览 |
| `GET /maintenance/drill/<id>/download/<frame>` | 下载所选提交点的恢复库 `.sqlite` |
| `GET /maintenance/drill/<id>/upload/<main\|wal>` | 取回该次演练保存的原始上传 |
| `GET /healthz` | 健康检查，返回当前 WAL 字节数 |

## 关键行为

**打开报表 = 固定读事务。** 报表页启动 `BEGIN` 并做一次读取，之后连接和事务一直
保持。期间所有读页都从同一事务读取，因此始终是“打开报表时”的快照。也正因为
如此，SQLite 的 TRUNCATE / RESTART 检查点会返回 busy，WAL 不能截断。

**迁出时报表仍可用。** 迁出按批把快照写入 `exports/<token>.sqlite`；每批之间
释放报表锁，所以迁出过程中翻页、录入、补正都照常工作。行数校验通过后，快照原子
改名落地，接着才提交并关闭原读事务。之后同一 `token` 链接从快照文件翻页。

**迁出成功后的数据视图。** 原链接继续显示打开报表时的数据：迁出前没翻到过的页，
迁出后从快照文件读取，内容与打开时一致；迁出后新录入或补正的读数不会出现在该
链接里（台账与新建报表能看到）。

**迁出失败。** 临时文件删除，原读事务保持不动，报表页提示“继续使用原读事务”，
翻页和录入都不受影响。可用 `WALRECLAIM_SIMULATE_EXPORT_FAILURE=1` 演练这条路径。

**截断结果。** 迁出成功后会立即尝试 `wal_checkpoint(TRUNCATE)`：
- 没有其他读事务：WAL 截断为 0 字节，报表页显示“WAL 截断成功”；
- 还有其他读事务：报表页显示“WAL 截断受阻”，并给出“重试截断”按钮；
  在维护页关闭或迁出其余报表后可重试。

## 恢复演练（停机取回的主库 + WAL）

采样库停机后，值班员会把主库和它的 `-wal` 一起拷回来做抽查。维护页的
“恢复演练”接收这两个文件，在隔离副本上回放，不需要停掉或改动值班台。

前提：**这一轮 WAL 尚未写回主库**。上传的主库页大小必须与 WAL 头一致，WAL
头（magic、版本、页大小、头校验和）必须有效；否则页面直接报错，不产生演练。

**提交点从哪来。** WAL 是一串帧，每帧是 24 字节帧头加一页数据；帧头里
`db size` 非零的帧是该事务的提交帧。演练从 WAL 头开始逐帧扫描：

- 只有连续、salt 与 WAL 头一致、校验和正确的帧才被接受；
- 只把完整提交帧列为可恢复提交点；
- 遇到残缺帧（截断）、校验失败帧或来自旧轮次（salt 不同）的帧就停止扫描，
  页面说明停在第几帧、原因是什么，并保留此前已收集的提交点。

**选择提交点。** 同一份上传可以反复选择不同帧，每次只回放到所选位置：把该
提交帧之前的帧覆盖到主库副本上，按提交记录的页数裁剪，写成独立的 SQLite
文件。上一次的恢复库会被替换，旧位置的下载链接随即失效，需要重新回放。

**预览与下载一致。** 页面预览直接读本次生成的恢复库；下载的就是同一个文件。
文件已切成回滚日志模式（无 `-wal` 依赖），单独拷走也能打开。

**出错时。** WAL 头无效、所选帧不是提交点、回放后 `PRAGMA integrity_check`
未通过，页面显示原因，本次不提供下载，并清掉上一次的恢复库。

**隔离。** 每次上传解包到 `WALRECLAIM_DRILLS` 下独立的 32 位十六进制目录，
演练只读写该目录；值班台的录入、补正、打开的报表都不受影响。

## 演示脚本

1. 维护页 → “写入并增大 WAL”，例如 300 条，WAL 明显增长；
2. 打开一个报表，再写入一批读数，维护页点“尝试截断 WAL” → 受阻；
3. 回到报表页点“迁出读快照”：
   - 若该报表是唯一读者，页面显示截断成功；
   - 若还有别的报表，页面显示受阻，可先关掉其他报表再点“重试截断”；
4. 原报表链接仍显示打开时的行数；而台账里的新读数已经可见；
5. 维护页 → “上传停机文件做恢复演练”：选一对演示用的主库/WAL，页面列出
   提交帧，选中一帧即可预览并下载恢复库。

生成一对演练文件（不经停机，直接从运行中的演示库复制，WAL 仍保持未写回）：

```bash
# 应用运行、WAL 中已有未写回主库的帧时执行
docker compose exec walreclaim sh -c \
  'cp /data/walreclaim.sqlite /data/demo-main.sqlite && \
   cp /data/walreclaim.sqlite-wal /data/demo-main.sqlite-wal'
docker compose cp walreclaim:/data/demo-main.sqlite ./demo-main.sqlite
docker compose cp walreclaim:/data/demo-main.sqlite-wal ./demo-main.sqlite-wal
```

在本地直接运行时，停掉 `python -m walreclaim` 之前用另一条连接保持数据库打开，
再复制 `walreclaim.sqlite` 与 `walreclaim.sqlite-wal` 即可；关键是复制前不要做
检查点，否则这一轮 WAL 已经写回主库，上传时页面会提示“没有可恢复的完整提交”。

## 环境变量

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `WALRECLAIM_DB` | `/data/walreclaim.sqlite` | 主库路径 |
| `WALRECLAIM_EXPORTS` | 主库同目录 `exports/` | 迁出快照目录 |
| `WALRECLAIM_DRILLS` | 主库同目录 `drills/` | 恢复演练的隔离副本目录 |
| `WALRECLAIM_BATCH_SIZE` | `200` | 每批拷贝行数 |
| `WALRECLAIM_BATCH_DELAY` | `0`（compose 中 `0.15`） | 每批之间让出时间，便于观察 |
| `WALRECLAIM_SIMULATE_EXPORT_FAILURE` | `0` | 设为 `1` 演练迁出失败 |
| `WALRECLAIM_SEED_DEMO` | `1` | 首次启动灌入演示数据 |
| `WALRECLAIM_PUBLISH_PORT` | `8080` | compose 暴露端口 |

应用关闭了自动检查点（`wal_autocheckpoint=0`），否则后台连接关闭时 WAL
可能被顺手清掉，截断动作就观察不到了；回收统一走页面上的显式截断。

## 测试

```bash
pip install -r requirements.txt
python -m unittest discover -s tests -v
```

覆盖：录入 / 非法录入 / 补正、分页、读事务固定 WAL、迁出释放事务、
迁出期间并发翻页与写入、迁出失败保留原事务、受阻截断与重试、快照下载与重启恢复；
恢复演练另见 `tests/test_recovery.py`：

- 只列连续有效帧中的完整提交，提交页大小随帧递增；
- 截断帧、校验失败帧、旧轮次 salt 帧都会停止扫描并保留此前提交点；
- WAL 头无效、页大小不匹配、非提交帧被拒绝；
- 同一份上传先后回放到不同提交点，预览与下载一致；
- 下载文件脱离 WAL 可打开（回滚日志模式、无 `-wal` 旁文件）；
- 完整性检查失败时页面报错且不提供下载；
- 演练不修改值班库，演练期间录入、补正、打开的报表照常工作。
