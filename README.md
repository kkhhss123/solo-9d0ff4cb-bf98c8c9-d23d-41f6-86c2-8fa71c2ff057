# 存储阵列扩容演练台（Flask + Docker Compose）

虚拟机还在读写，值班员给阵列加一块数据盘：把 **2 数据 + 1 XOR 校验** 的旧条带，
在线改排为 **3 数据 + 1 XOR 校验**，每步最多迁 6 块；迁移期间其他组照常读写，
切换不丢已确认写入，切完回收本组旧块；支持在新条带写齐前“断电”，重启后读回
已确认写入并从检查点续迁；全部迁完才开放 6 个全零新块；网页可直接核对盘上校验块。

同时提供**增量备份标记**：值班员在网页填上次保存的标记，就能拿到此后
“成功写入”或“新开放”的逻辑块号（每块只列一次、可点开读块）；首次查询给出全部
可读块；清单与本轮新标记取自同一时点；扩容搬块不计入，6 个新块只在开放时列一次；
查询只读变更流水、不扫盘块，重启后旧标记仍可查到已确认写入。

---

## 1. 几何模型（为什么是 12 → 18、新增 6 块）

四个持久目录 = 四块盘：

| 目录 | 角色 |
|---|---|
| `volumes/disk1` | 数据盘 d0（旧布局在用） |
| `volumes/disk2` | 数据盘 d1（旧布局在用） |
| `volumes/disk3` | **本次新加入的数据盘 d2**（旧布局时空闲） |
| `volumes/disk4` | 专用 XOR 校验盘 P（两种布局都做异或校验） |

- 块大小固定 `BLOCK_SIZE=4096` 字节。
- 初始 **12 个逻辑块 0–11**，按旧 `2+1` 组成 6 个旧条带 `s0..s5`：
  `s_k = (块 2k 在 disk1, 块 2k+1 在 disk2, P 在 disk4/old/s{k}_p.bin)`。
- 每块盘有 6 个条带槽位。改排为 `3+1` 后，6 槽 × 4 盘 = 6 个新条带 `t0..t5`，
  可容纳 18 个数据块：
  - 原 12 块重排进 `t0..t3`（每 3 块一条带）；
  - `t4/t5` 是 **6 个全零新块 12–17**，迁移全部完成后才开放读写。
- 12 块按每 6 块一个迁移组，正好两组、每步上限 6 块：

| 组 | 逻辑块 | 旧条带 | 新条带 |
|---|---|---|---|
| A | 0–5 | s0,s1,s2 | t0,t1 |
| B | 6–11 | s3,s4,s5 | t2,t3 |

每组迁移：逐块复制并落检查点 → 组写锁内按旧盘最终对账 → 重算两条新条带 XOR
→ 原子写“已提交”状态完成切换 → 删除该组 3 个旧条带的 9 个旧块文件。

---

## 2. 目录结构

```
.
├── app/
│   ├── storage.py          # 核心引擎：几何/读写/XOR/迁移状态机/崩溃恢复/核对/增量流水
│   ├── server.py           # Flask：HTML 页面 + JSON API + 表单路由 + 断电钩子
│   ├── templates/          # 总览页、块详情页、增量备份页、错误页
│   └── static/style.css
├── selftest.py             # 交付自测（真实子进程 + HTTP + 杀进程/重启，147 项断言）
├── vm_load.py              # 可选：模拟虚拟机持续读写，观察在线迁移与断电重启
├── requirements.txt
├── Dockerfile
├── docker-compose.yml      # raid-expander 服务 + 可选 selftest profile
└── volumes/                # 持久卷（compose 绑定挂载；运行后产生 disk1..4/state）
    ├── disk1/ disk2/ disk3/ disk4/
    └── state/              # migration_state.json、crash_arm.json、change_journal.jsonl
```

运行后实物文件名：

- 旧块：`disk{1,2}/old/s{条带}_d{角色}.bin`、`disk4/old/s{条带}_p.bin`
- 新块：`disk{1,2,3}/t{条带}_d{角色}.bin`、`disk4/t{条带}_p.bin`
- 迁移检查点：`volumes/state/migration_state.json`（逐块 `copied[6]` + 组状态）
- 增量变更流水：`volumes/state/change_journal.jsonl`（追加式，逐条 fsync；
  首行为 `journal_header`，含流水 ID，标记里的 ID 就来自它）

---

## 3. Docker Compose 启动（推荐交付方式）

```bash
docker compose up --build
# 浏览器打开 http://localhost:5000
# 端口冲突时： HOST_PORT=5080 docker compose up
```

四个盘目录与 `state` 都绑定挂载到 `./volumes/`，容器删除/重建后数据与迁移进度仍在。
`restart: unless-stopped`：应用 `os._exit(42)` 模拟断电后，Docker 会像“重新来电”
一样自动拉起容器，启动时自动恢复。

容器内跑交付自测（会另起临时实例，不碰 `./volumes`）：

```bash
docker compose --profile test run --rm selftest
```

### Compose 下的断电续迁演练（网页）

1. 打开首页，在“💥 模拟断电”里选 `每块检查点后（指定第 n 块后）`，`n=4`，点“武装”。
2. 在“② 条带扩容迁移”面板点 **执行下一迁移步（≤6块）**（或只迁 B 组）。
3. 进程在第 4 块检查点后以 42 退出，网页连接中断；`unless-stopped` 自动重启容器。
4. 刷新首页：B 组显示 `复制中 4/6`；之前写入的块全部能读回。
5. 再点一次迁移：报告 `skipped=[6,7,8,9]`、`copied_now=[10,11]`，随后切换、回收。
6. 两组完成后“🔓 6 个全零新块 12–17 已开放”，“③ 盘上校验块核对”全绿。

也可以用红色 **⚡ 立即切断电源（os._exit）** 按钮模拟无钩子的硬退出。

---

## 4. 不用 Docker 的本地运行

```bash
python3 -m pip install -r requirements.txt
DATA_ROOT=./data-demo python3 -m app.server     # http://127.0.0.1:5000
# 也兼容： DATA_ROOT=./data-demo python3 app/server.py

python3 selftest.py                               # 交付自测
python3 vm_load.py --block 7 --peer 2             # 另开终端：虚拟机持续读写
```

本沙箱没有系统 pip/Flask，实际自测时把依赖装到了 `/tmp/pydeps`：

```bash
PYTHONPATH=/tmp/pydeps python3 selftest.py
```

---

## 5. HTTP / JSON API 速览

| 方法与路径 | 说明 |
|---|---|
| `GET /` | 总览页：状态、块面板、迁移、断电武装、盘上 XOR 核对、四盘文件清单 |
| `GET /blocks/<n>` | 块详情：文本/hex、当前物理映射、该条带校验块 hex 与重算值 |
| `GET /backup?marker=...` | 增量备份查询页（标记留空=首次查询）；结果含块面板与“本轮新标记” |
| `POST /web/blocks/write` | 表单写入（字段 `block`,`data`） |
| `POST /web/migrate/step` | 表单执行下一迁移步（字段 `group` 可空/A/B） |
| `POST /web/crash/arm` / `/web/crash/disarm` / `/web/admin/halt` | 断电演练表单 |
| `GET /api/health` | 健康检查 |
| `GET /api/status` | 几何、组状态、逐块复制位、是否开放新块、断电武装 |
| `GET /api/blocks/<n>` | 读块：`text`/`hex`/`all_zero`/物理位置 |
| `POST /api/blocks/<n>/write` | 写块：JSON `{"data":"文本"}` 或 `{"hex":"..."}`（自动补零到 4096） |
| `GET /api/backup/changes?marker=...` | 增量备份查询：省略 `marker` = 首次查询全部可读块；返回 `blocks`（每块一次）、`changes`（首次出现的流水事件）与同一时点的 `marker`；非法标记返回 400 |
| `POST /api/migrate/step` | 迁移一步：JSON `{"group":"A"}`（可空=下一个未完成组） |
| `POST /api/migrate/pause` | 确定性演示：`{"after":2}`，复制第 2 块后把迁移线程挂在中途 |
| `POST /api/migrate/resume` | 释放暂停栅栏，迁移继续（120s 安全超时自动释放） |
| `GET /api/verify` | 按当前映射核对全部在线条带（直接读盘重算 XOR，含 SHA-256） |
| `GET /api/parity?layout=new&stripe=0` | 某条带盘上校验块完整 hex 与期望 hex 比对 |
| `GET /api/disks` | 四个持久目录的实物文件/大小清单（看旧块消失、t4/t5 零块出现） |
| `POST /api/admin/arm-crash` | `{"point":"after_block","n":4}`，另有 `new_data_before_parity`、`after_parity_before_commit`、`after_commit_before_reclaim` |
| `POST /api/admin/disarm` / `POST /api/admin/halt` | 解除武装 / 立即 `os._exit(43)` |

curl 示例：

```bash
curl -s -X POST localhost:5000/api/blocks/3/write \
  -H 'Content-Type: application/json' -d '{"data":"confirmed-write-42"}'
curl -s localhost:5000/api/blocks/3
curl -s -X POST localhost:5000/api/migrate/step -H 'Content-Type: application/json' -d '{}'
curl -s localhost:5000/api/verify | python3 -m json.tool

# 增量备份：首次查询拿标记 → 之后带标记查询变化块
curl -s 'localhost:5000/api/backup/changes'
# {"ok":true,"first_query":true,"marker":"v1:6a6c285ef287:0","blocks":[0..11],...}
curl -s 'localhost:5000/api/backup/changes?marker=v1:6a6c285ef287:0'
# {"ok":true,"marker":"v1:6a6c285ef287:2","blocks":[2,5],"changes":[...],...}
```

---

## 6. 关键正确性设计

1. **所有持久写都是崩溃安全的**：同目录 `.tmp-*` → 写满 → `fsync文件` →
   `os.replace` → `fsync目录`。读端永远只看到完整的旧文件或完整的新文件。
2. **逐块检查点续迁**：每复制完一块（新数据文件 fsync 后）立刻把
   `copied[i]=true` 原子写入 `migration_state.json`。断电重启后跳过已完成块。
3. **已确认写入不丢**：未提交前，所有写都落在旧 `2+1` 条带并同步重算旧 XOR、
   fsync 后才返回成功。组切换时在**组排他写锁**内从旧盘重新对账刷新全部 6 块，
   因此“已复制之后又被在线改写”的块也不会丢更新。
4. **迁移与在线 IO 的并发**：每组一把写者优先 RW 锁——普通读写持共享锁，
   最终切换持排他锁；不同组是不同锁，迁 A 时 B 的读写完全不被阻塞（自测实测 5ms）。
   同条带内再用互斥锁保证“写数据 + 重算 parity”原子。
5. **切换点原子可见**：组状态 `copying → committed → done`，只有 `committed/done`
   后读路径才走新几何；状态文件原子 rename，不存在半切换映射。
6. **回收崩溃窗口可恢复**：提交后才删旧块；若死在回收途中，重启发现 `committed`
   会幂等补删并置 `done`。删除后 fsync 目录。
7. **新块最后开放**：两组都 `done` 后先创建 `t4/t5` 的 6 个全零数据块和零校验，
   再原子置 `new_blocks_unlocked=true`；此前对 12–17 的读写一律 `423 Locked`。
8. **断电武装是一次性的**：触发硬退出前先持久删除 `crash_arm.json`，
   所以重启后不会反复在同一点“断电”；也提供 disarm。
9. **网页核对只读盘上实物**：`/api/verify` 不使用任何内存缓存，直接从
   disk1..4 读数据块与校验块，重算 XOR 后逐字节比较，并给 SHA-256/hex。
10. **增量备份变更清单**（`state/change_journal.jsonl` + 内存索引）：
    - 只记两类事件：`write` = 经 `write_block()` 成功确认（数据与 XOR 均已 fsync）
      的逻辑块写入，**写回原值同样记**；`open` = 6 个新块 12–17 首次开放。
      迁移的复制、最终对账、校验重算、旧块回收都不经过记账点，所以**扩容搬块不记**。
    - 标记格式 `v1:<12位流水ID>:<序号>`。流水 ID 首次创建时随机生成并写入
      `journal_header` 行；序号是该流水内单调递增的事件号。ID 不匹配或序号超过
      流水尾都判为非法标记（HTTP 400），避免把别的阵列/伪造标记当成本阵列的快照。
    - 查询在流水锁内一次性取 `snapshot_seq` 与记录切片，返回清单与新标记
      **严格同一时点**；`prev_seq < seq <= snapshot_seq` 的事件才计入，因此
      上一轮已列出的块不会重复出现，查询返回后新发生的写入只会被下一轮标记看到。
      `write` 在返回“成功”之前就 fsync 落盘，故不会出现“写成功但任何标记都查不到”。
    - 每块只列一次（同一块多条 write 取首次出现的事件）；`open` 事件一次覆盖 6 个
      新块。首次查询（无标记）返回全部当前可读块（12 或 18 个），不虚构 changes。
    - 查询只遍历内存流水（启动时一次性载入 JSONL），**不读任何盘块**（自测用插桩
      统计 `_read_block_file` 调用数 = 0）。重启后重放同一流水，旧标记照常可用。
    - 追加写崩溃安全：每条一行 + fsync；启动时跳过坏尾行并截断到最后一个完整换行，
      防止半行与下一次追加粘连；若“开放状态已落盘、open 流水未写”的窗口断电，
      启动 `_recover` 会补记 open。

---

## 7. 实测结果（交付前真实执行）

执行环境：Debian 12（沙箱），Python 3.11.2，Flask 3.1.3（装在 `/tmp/pydeps`）。
**本沙箱没有 docker / docker daemon / root，因此 `docker compose up --build`
未能在本机实跑**；`docker-compose.yml` 已通过 PyYAML 解析核对，待有 Docker 的主机实测。

### 7.1 自动化自测 `selftest.py`

命令（前后多轮运行，含连续稳定性复跑与加固后的回归，结果一致、无时序抖动）：

```bash
PYTHONPATH=/tmp/pydeps python3 selftest.py
```

最近版本：**147 项断言全部 PASS，0 FAIL，耗时约 20 秒**（另连续复跑无抖动）。覆盖七个场景：

- **场景0 确定性暂停栅栏**：`/api/migrate/pause {"after":2}` 让 A 组迁移真的挂在
  `2/6`；此时 B 组块 9 写入成功且不阻塞，改写已复制的块 0 也在恢复后完整保留；
  resume 后正常切换、校验正确。
- **场景1 迁移中写入 + 第4块后断电 + 重启续迁（主验收）**
  - 初始 12/总 18、步长上限 6、块 12/15 在迁完前返回 `423`；
  - 12 块逐一写入并读回；6 个旧 `2+1` 条带 XOR 全对；
  - 首页 HTML 渲染、表单 `/web/blocks/write` 写入成功；
  - A 组后台迁移期间：其他组 B 的块 7 写入成功，延迟 **5ms（< 2s 阈值）**；
    对“已复制块 0 / 未复制块 1”的改写在切换后全部读回一致；
  - A 一步迁满 `[0..5]`、`switched=true`、回收 **9** 个旧文件；
    A 的 t0/t1 与 B 的 s3/s4/s5 同时校验正确；旧文件确已删除、B 旧块仍在；
  - B 组写入 `precrash-*` 已确认数据后，武装 `after_block n=4`，
    迁移请求收到 `RemoteDisconnected`，子进程退出码 **42**；
  - 断电现场：状态文件 `copying / copied=[T,T,T,T,F,F]`；
    t3 缺 block10/11，`t2_p/t3_p` 尚不存在（确为“新条带写齐前”）；
    武装文件已一次性删除；
  - **重启后、续迁前**：12 个块的已确认写入全部读回一致，状态识别为 4/6；
  - 续迁报告 `skipped=[6,7,8,9]`、`copied_now=[10,11]` 并完成切换；
  - 完成后 t0..t5 XOR 全对；块 12–17 开放且全零；写块 12/17 后 t4/t5 仍正确；
  - 绕过应用直接按盘上文件重算 XOR，t0..t5 全部一致；`disk*/old/*` 零残留。
- **场景2 `after_parity_before_commit` 断电**：新校验已落盘但提交标记未写，
  退出码 42；重启后数据全在，续迁走最终对账并切换成功，校验全对。
- **场景3 迁移途中 `SIGKILL -9`**：强杀前对块 0 的写入已确认；重启后数据一致、
  保留 `2/6` 进度；续迁 A（只搬剩余 4 块）与 B 均成功，最终校验全对。
- **场景4 `after_commit_before_reclaim` 断电**：状态已是 `committed`、B 组旧块
  仍在盘上时退出；重启自动幂等补回收、置 `done`，并在恢复路径上开放 6 个新块，
  数据与 XOR 全对。
- 另外用一次性脚本实测了 `new_data_before_parity` 断电点：退出码 42、校验尚未生成，
  重启后 12 块全在，续迁跳过全部 6 块（复制阶段已完成）直接对账切换，校验正确。
- **场景5 增量备份标记（主验收之一）**：首次查询返回 0..11 与合法标记；块 0 连写两次
  相同值 + 块 3 一次，带旧标记查询得到 `blocks=[0,3]`、`changes` 只含每块首次事件；
  用新标记立刻再查为空且标记不变；纯读取不产生记录；旧标记可重复查询。
  A 组扩容搬 6 块后清单为空（**搬块不记**）；B 组迁移进行中写块 7，完成后清单恰为
  `[7,12..17]`，不含仅被搬动的 6/8/9/10/11，6 个新块共用同一条 `open` 流水；
  重启后旧标记仍查到重启前已确认写入的块 10，重启后新写入也能被重启前的标记查到；
  非法/越界/过期流水 ID 标记均 400；`GET /backup` 页面渲染正常、可点开读块。
- **场景6 查询不扫盘块**：进程内对 `_read_block_file` 插桩，变化查询与空结果查询
  读数均为 0；重新实例化后旧标记重放一致；人为写入半行尾记录后重启，半行被丢弃且
  后续追加可正常解析；模拟“开放状态已落盘、open 流水未写”后重启，补记 12..17。
- **场景7 写入/查询高频交错（4 秒，实测约 340 次成功写入 / 约 2380 次查询，0 错误）**：
  链式推进标记，所有成功写入的块都能在某个标记区间内出现，终态清单清空且标记可继续用。

结尾输出：

```
================================================================
结果：147 通过，0 失败
全部自测通过 ✅
```

### 7.2 额外手工冒烟（真实起 HTTP 服务 + curl）

- `GET /api/health` → `{"ok":true,...}`；
- `GET /` 200，包含“按块号读写 / 条带扩容迁移 / 盘上校验块核对 /
  持久目录实物清单 / 模拟断电”全部区块；
- `GET /blocks/4` 200，显示物理映射与“XOR 一致”；
- `GET /api/parity?layout=old&stripe=2` → `match=true`，完整 hex 8192 字符；
- 表单武装/解除断电点返回 302，`/api/status` 中武装状态正确；
- 两次表单迁移后 `phase=completed, new_blocks_unlocked=true`，
  首页出现“✅ 扩容完成 / 🔓 已开放读写 / 所有在线条带校验正确”，
  块 13 读回 `all_zero=true, layout=new, stripe=4`；
- `python app/server.py`（非 `-m` 方式）同样可启动；
- `vm_load.py` 实测连续 5 轮写读一致并正确显示 `old/s3` 映射；
- 增量备份 HTTP 冒烟（真实起服务 + curl）：首次查询 `blocks=0..11`，
  表单写入块 2 后 API 写块 5 两次；带标记查询 `blocks=[2,5]`、`changes=[(2,1),(5,2)]`；
  A 组迁移后带新标记查询为空；B 组迁移+开放后查询 `blocks=[12..17]`（同一 `open` 序号）；
  重启后带最初标记查询到 `[2,5,12..17]`；非法标记 400；首页与 `/backup` 页面 200。

---

## 8. 待补工作 / 已知限制（如实说明）

1. **Docker Compose 未在本沙箱实跑**：环境无 `docker` 可执行文件、无 daemon、
   无 root/sudo。Dockerfile/compose 仅做了 YAML 解析与配置核对，
   需在装有 Docker Engine + Compose v2 的主机执行
   `docker compose up --build` 与 `docker compose --profile test run --rm selftest`
   做最终确认。
2. **生产级服务化不足**：容器内是 Flask 开发服务器 + 单进程多线程，
   RW 锁/迁移忙锁是进程内原语；**不要直接开多 worker（gunicorn -w>1）**，
   否则需要把迁移锁/进度选举改成文件锁或外部协调。上生产应换 gunicorn/waitress
   单进程多线程或补齐跨进程锁。
3. **断电模拟不是物理拔盘**：用 `os._exit(42)` 与 `SIGKILL -9` 模拟主机掉电，
   验证的是应用层 rename+fsync 协议与状态恢复；未验证磁盘自身写缓存丢失
   （真实场景需关磁盘写缓存或带电池保护），也未做整机掉电测试。
4. **无鉴权 / HTTPS / 审计**：演练工具默认信任所有访问，`/api/admin/halt`
   尤其危险，仅限隔离实验网；如需给值班员日常使用应加登录与权限。
5. **几何固定**：4 盘、4096B、2+1→3+1、12→18 是按本题参数固化的演练模型，
   不是任意盘数/任意条带宽度的通用 RAID 引擎；暂不支持坏盘重建
   （只有只读 XOR 核对）。
6. **未做真实浏览器人工点击/视觉验收**：沙箱无浏览器；HTML 页面经 curl、
   表单 POST 与模板渲染冒烟，主要功能由 HTTP 级自测覆盖，
   样式/交互建议交付前在浏览器里再点一遍。
7. **监控指标较基础**：目前只有 JSON 状态与网页清单，未接 Prometheus/告警；
   迁移耗时、字节数、校验不一致事件等可进一步埋点。
8. **增量变更流水是演练级实现**：
   - 流水**只增不减**，没有压实/截断/归档（长时间运行会持续增长；查询仍是内存 O(n)
     过滤，规模大时应加序号索引或分段文件）。
   - 标记只捕获两类事件（成功数据写入、新块开放）；**非 API 途径改盘**（例如
     在宿主机直接改 `volumes/` 里的块文件）不会进清单；也不覆盖迁移本身带来的
     块“物理位置”变化——这是有意为之（“扩容搬块不记”）。
   - 流水文件与块文件在同一个 `state` 绑定卷上，`journal_header` 的流水 ID 靠
     它区分阵列；删除 `state/change_journal.jsonl` 等于换了一个新流水，旧标记会
     被判为 400（需要重新做首次查询）。没有跨进程协调，仍要求单进程多线程部署。

