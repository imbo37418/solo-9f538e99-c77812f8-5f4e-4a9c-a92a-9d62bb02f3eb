# ConfigMap 发版演练（目录挂载 vs subPath）

用 FastAPI 在本地模拟 Kubernetes ConfigMap 发版后两种挂载方式的行为差异，
用**真实 HTTP 样例进程**（非 mock）演示受控滚动换版。

## 语义映射

| K8s 行为 | 本地模拟 |
| --- | --- |
| ConfigMap 写到数据卷 | `DATA_DIR/configmap/` 每键一个文件，发版 = 临时文件 + rename 原子替换 |
| 目录挂载：发版后原进程读到新文件 | `dir-main` 组进程每次请求实时读目录，**不重建** |
| subPath：绑定挂载不随发版更新 | 控制器在进程启动时把键正文复制成该进程私有快照文件 |
| subPath 只在所挂文件正文变更时重建 | 发版时按键正文哈希对比，没变就不重建该组 |
| Pod 重建 | 杀掉旧样例进程、起新样例进程（新 PID、新快照） |
| 就绪探针 / 未就绪不接单 | 样例进程 `/healthz`，控制器只把请求路由给 ready 进程 |
| maxSurge=1（全场） | 存活进程数（含等待就绪的候选）≤ 总期望副本 + 1 |
| 候选启动失败 | 注入 `FAIL_START`，进程非零退出；旧进程继续服务，名额释放后可重试 |
| 同键连发时旧候选被取代 | 未就绪候选立即撤下：不接单、不替换在服副本；退出前仍占名额，退出后不计失败/不退避 |

## 预置拓扑

| 组 | 挂载方式 | 所挂键 | 副本 |
| --- | --- | --- | --- |
| `dir-main` | 目录挂载 | 整个 configmap 目录 | 1（`DIR_REPLICAS` 可调） |
| `sub-single` | subPath | `greeting.txt` | 1 |
| `sub-pair` | subPath | `features.txt` | 2 |

## 运行

本地（Python 3.11+）：

```bash
pip install -r requirements.txt
DATA_DIR=./data uvicorn app.controller:app --port 8000
```

Docker Compose（样例进程由控制器在容器内以子进程拉起，无需 docker-in-docker）：

```bash
docker compose up --build
```

打开 http://127.0.0.1:8000/docs 即可在 Swagger UI 里发版、查组、试发请求。

## API

| 方法/路径 | 说明 |
| --- | --- |
| `GET /configmap` | 当前版本与所有键正文 |
| `POST /configmap/publish` | 发版：改**现有键**的文本；可带 `delay_ready_seconds`（暂缓候选就绪）、`fail_start`（候选启动失败，一次性），并可用 `group_options` 按组覆盖 |
| `GET /groups` | 各组运行/就绪进程数、成员明细、全场名额占用（`extra ≤ 1`） |
| `POST /groups/{name}/call` | 向组内随机就绪进程发请求，返回实际接单进程（id/pid）和它实读的配置 |
| `POST /groups/{name}/retry` | 候选失败释放名额后立即重试（另有 6s 自动重试） |
| `GET /rollouts` | 各组换版状态；**所有副本实读值符合新版才报完成**，`last_rollout.version` 为触发本组的版号 |
| `GET /events` | 调度事件流水 |

## 换版调度规则（`app/controller.py` 引擎）

1. 每组始终 ≥1 个就绪进程：就绪数 ≥2 的组**先杀一个旧进程再开候选**（不占全场名额）；
   单副本组只能占用全场唯一的 +1 名额起候选，名额被占时 `waiting_slot`。
2. 候选未就绪不进路由；候选就绪后若超出期望副本，退役旧进程。
3. 候选启动失败：进程退出被收割、名额立即释放，旧进程继续服务，
   6s 后自动重试或手动 `POST /groups/{name}/retry`（fail 注入为一次性，重试即正常）。
4. 完成判定：组内无候选、无旧版进程，且**逐个调用 `/serve` 核对实读值**全部等于本组目标正文。
5. 同一键连续发版：已被新目标取代的未就绪候选立即撤下，**不接单、不替换在服副本**；
   它退出前仍占全场名额，退出后静默收割——**不计入新目标的失败、不触发退避**。
   名额一释放就起最新候选，无须等被撤候选原定的就绪时间。
   单副本组在新候选就绪前始终由**原进程**继续接单；若下一次只改另一键，本组按原目标继续换版。
6. 完成记录里的 `version` 是**触发本组本次换版的发布版号**（换版期间只改别的键也不会串号），
   且必须是所有就绪副本**实读正文**都符合该目标。

## 一键演练

```bash
python scripts/demo_interleaved.py        # 需控制器已在 8000 端口运行
```

- 场景A：两键同改，`sub-single` 候选暂缓 25s 占住名额 → `sub-pair` 先杀旧再开新，4.6s 换完两台；全程 `extra ≤ 1`、每组都有就绪进程接单；25s 后单副本组完成；`dir-main` PID 不变读到新文件。
- 场景B：单副本候选注入启动失败 → `retry_pending`、旧进程继续接单 → 手动重试后完成（`attempts=2`）。
- 场景C：只改 `features.txt` → `sub-single` 不重建；同文本再发版 → no-op；新增键 → 400。
- 场景D：同键连发两版（v2 候选暂缓 8s 未就绪时再发 v3）→ v2 候选被撤下、从未接单；
  撤下退出前 `extra` 始终 ≤1，退出后最新候选立刻起，完成记录 `attempts=0`、版号=v3。
- 场景E：本组换版中只改另一键 → 本组仍按原 greeting 目标完成，`last_rollout.version`
  记录触发本组的版号（不是全局最新版号）。

## 已验证 / 待补

已验证（本机 Python 3.11，使用系统 Python + 临时依赖目录运行控制器与演练脚本）：
- 换版前基线：原三场景（A/B/C）全部断言通过；
- 修复后：原三场景 + 新增场景 D/E 共 59 项断言全部通过；
- 额外压力脚本（不随仓库提交）：sub-pair 双副本连发、单副本快速连发 6 版含失败注入，
  断言“被取代候选从不接单、extra 始终 ≤1、最终收敛且版号正确”全部通过。

待补：
- 本环境无 docker，`Dockerfile`/`compose.yaml` 未实际构建运行（首跑前请 `docker compose up --build` 验证）。
- 控制器重启不恢复现场（会清理残留进程重新拉起）；版本号持久化在 `DATA_DIR/version.txt`。
- 就绪进程意外退出有补位，但多进程同时宕机等极端情形未做精细处理。
- 无认证/TLS，仅限本地演练。
