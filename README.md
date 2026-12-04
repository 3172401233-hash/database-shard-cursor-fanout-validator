# database-shard-cursor-fanout-validator

分片游标扇出（cursor fan-out）验证器：向多个分片打开游标、协调器做 k-way 归并，并在**游标超时重连返回旧位置、重复排序键、分片重启、取消**等故障下，计算每个分片应继续的位置与合并顺序，输出重复行、漏行和恢复动作。

本项目使用 Node.js `v24.16.0` 开发与验证，**零第三方依赖、不连接任何数据库**：所有分片都是 `src/shard-sim.js` 中的内存模拟实现，游标是编码后的偏移量，故障通过脚本注入；`node --test` 与 `node scripts/verify.mjs` 都不会发起网络或数据库连接。

## 背景：要验证的缺陷

查询在 N 个分片上各自打开游标，协调器按排序键归并。典型事故链路：

1. 分片 A 的游标在某一次 fetch 超时；
2. A 重连后返回**旧游标位置**（例如 offset 1 而非已合并到的 offset 3），重放 `a1,a2,a3`；
3. 另一分片 B 已经返回并缓冲/发出了后续行（如 `b2@104`）；
4. 朴素协调器不去重、不做顺序守卫、也不 barrier 等待停滞分片，于是输出出现重复行（`a1,a2` 再次出现）和错位（`104` 之后又冒出 `101/102/103`）；
5. 分片重启还可能切换快照、丢失行，旧游标全部失效，导致漏行。

本验证器用确定性输入复现上述过程，并给出正确的续跑位置、合并顺序和恢复动作。

## 快速开始

环境要求：Node.js `24.16.0`（已在本机用 `node -v` 确认输出 `v24.16.0`）。无需 `npm install`。

```bash
# 运行全部测试（题目要求的命令）
node --test

# 运行端到端验证脚本（场景分析 + 运行时故障注入 + 取消续跑断言）
node scripts/verify.mjs

# 生成默认超时场景的中文文本报告
node src/cli.js

# 指定场景并输出 JSON（可供其他工具消费）
node src/cli.js scenarios/timeout-reconnect.json --json

# 严格模式：恢复后仍有漏行/重复/乱序时退出码为 1
node src/cli.js scenarios/shard-restart.json --strict
```

`package.json` 中也提供了 `npm test`、`npm run verify`、`npm run report` 脚本，底层分别等价于上述命令。

## 输入契约（场景 JSON）

顶层字段：

| 字段 | 说明 |
| --- | --- |
| `name` | 场景名 |
| `sortKey` | 排序键字段名，支持点路径如 `meta.ts`；也可在每行直接放 `key` |
| `direction` | `asc`（默认）或 `desc` |
| `shards[]` | 分片输入列表 |

每个分片字段（对应题目要求的 shard、cursor、排序键、快照、已读取行、重连事件）：

| 字段 | 说明 |
| --- | --- |
| `id` / `shard` | 分片标识，作为总排序的最后 tie-break |
| `snapshot` | 游标打开时固定的快照 ID（MVCC 快照） |
| `cursor` | 协调器当前持有的游标字符串（支持 `cur_<base64url>` 编码令牌，也接受 `cur-a:3` 这类可读形式） |
| `cursorOffset` | 游标对应的下一行偏移量；与 `cursor` 二选一或互相校验 |
| `rows[]` | 该分片在快照中的行，每行至少有 `id` 和排序键值，可选 `tie` |
| `readRows[]` | 协调器已从该分片成功读取的行 ID（按分片有序顺序） |
| `deliveredRows[]` | 已被协调器合并并输出的行 ID；省略时回退为 `readRows` |
| `events[]` | 时间线事件：`timeout`（可带 `call`/`delay`）、`reconnect`（带 `returnsCursor`/`returnsOffset`/`replayedRows`）、`restart`（带 `newSnapshot`/`rows`） |
| `restart` | 可选的分片重启配置，等价于一个 `restart` 事件 |

内置场景：

- `scenarios/timeout-reconnect.json`：游标超时 + 旧位置重连 + 跨分片重复排序键（`ts=100/102/104`）。
- `scenarios/duplicate-sort-keys.json`：三个分片存在相同排序键，验证总序 tie-break。
- `scenarios/shard-restart.json`：分片重启切换快照且新快照丢失 `r1`，验证快照重基与漏行修复动作。

## 输出内容

`analyzeScenario(input)` 与 CLI/JSON 报告返回：

- `shards[].resumeOffset` / `resumeCursor`：**每个分片应继续的位置**（无重启时等于已读取边界 `readRows.length`；重启后在新快照上按 `(sortKey, tie, id)` 边界前跳）。
- `shards[].checkpointOffset`：最后一个已合并行的检查点偏移（取消/崩溃后持久化恢复用）。
- `mergeOrder` / `mergeOrderDetails`：所有有效行按 `(sortKey, tie, shard, id)` 总序计算的正确合并顺序。
- `pendingOrder`：排除已 `deliveredRows` 后剩余待合并顺序。
- `duplicates`：重复行（ID、分片、键、出现次数、来源：初次读取/哪次重连重放）。
- `missing`：漏行与快照差异，`severity: "gap"` 包括重启后快照丢行（`dropped-in-restart-snapshot`）和游标超前跳过行（`skipped-by-ahead-cursor`）；`info` 表示重启后新增行。
- `recoveryActions`：有序恢复动作，代码包括 `REOPEN_CURSOR`、`DEDUPE_REPLAY`、`SEEK_TO_CHECKPOINT`、`REBASE_SNAPSHOT`、`REPAIR_GAP`。
- `naive`：朴素故障协调器的投影输出 `emittedOrder`、`duplicates`、`orderViolations`，用于量化事故中的重复与错位。
- `invariants`：`recoveredSorted`、`recoveredUnique`、`recoveredComplete`、`naiveSorted`、`naiveUnique`。

运行时 `FanoutCoordinator` 的结果还包含 `rows`（带 `mergeSeq`）、`events`、`duplicates`、`misorders`、`recoveries`、`checkpoints` 与 `status`（`completed` / `cancelled` / `failed`）。

## 正确的游标扇出与恢复协议

1. **总序比较**：排序键相等时依次用 `tie`、行 `id`、分片 `id` 决胜，保证重复排序键下顺序确定、可重复。
2. **检查点随合并推进**：只有行被选中并输出后，才把该分片游标推进到该行之后；已读取但未合并的行留在分片队列中（`readRows` 与 `deliveredRows` 区分）。
3. **超时重连不信任旧位置**：重连返回的游标若落后于该分片检查点偏移、或快照 ID 不一致，记录 `SEEK_TO_CHECKPOINT` 并从最后确认游标重新拉取；重放批次先经过全局行 ID 去重和“不得早于上一输出行”的顺序守卫。
4. **乱序头恢复**：若队列头部早于最后已输出行（旧重放混入），记录 `misorders`，清空该分片队列并回退到检查点前跳。
5. **分片重启**：捕获 `SHARD_RESTARTED`/`CURSOR_INVALID`，旧快照游标作废；用最后已合并行的 `(key, tie, id)` 调用 `seekAfter` 在新快照重建游标（`REBASE_SNAPSHOT`）；若对比输入快照发现新快照缺行，输出 `missing` 与 `REPAIR_GAP`（重新扫描/从副本恢复/告警），而不是假装完整。
6. **部分结果与取消**：`AbortSignal` 贯穿 fetch 与等待；取消时停止拉取，返回已输出的有序前缀和每个分片的检查点。用 `initialCursors: checkpointCursorMap(result)` 新建协调器即可续跑，前缀 + 续跑结果等于一次性全量顺序且无重复。

## 目录结构

```
package.json              # ESM 项目，test/verify/report 脚本，无依赖
src/order.js              # 排序键比较、总序 tie-break、游标编解码
src/errors.js             # 超时/游标失效/重启错误与 Abort 判定
src/shard-sim.js          # 内存 MockShard：排序行、游标、故障脚本、重启、键边界 seek
src/coordinator.js        # FanoutCoordinator：k-way 合并、去重、顺序守卫、恢复、取消
src/analyze.js            # analyzeScenario：场景归一化、续跑位置/合并顺序/重复/漏行/恢复
src/scenario-run.js       # 声明式场景 -> 可运行 MockShard 故障脚本
src/report.js             # 中文文本报告渲染
src/cli.js                # 命令行入口（文本/JSON/--strict）
scenarios/*.json          # 三个内置验证场景
scripts/verify.mjs        # 端到端验证与断言（含取消续跑、重放去重、重启）
test/*.test.js            # node:test 测试套件
```

## 测试覆盖

执行 `node --test` 会运行 `test/` 下全部测试：

- `test/order.test.js`：标量/复合排序键、重复键总序 tie-break、点路径、游标编解码。
- `test/analyze.test.js`：三个场景的续跑位置、合并顺序、重复/漏行/恢复动作、朴素投影的错位检测、超前游标、非法输入。
- `test/coordinator.test.js`：
  - 游标超时 + 旧位置重连的端到端恢复（题目要求的超时用例）；
  - 重放批次中 `a1/a2` 去重且最终顺序正确；
  - 重复排序键跨分片确定性合并（题目要求的重复键用例）；
  - 分片重启 + 新快照键边界重基（题目要求的分片恢复用例）；
  - 取消后保留 4 行前缀与检查点，续跑拼接等于全量顺序；
  - 在途 fetch 被 abort 时干净取消；
  - 故障分片重复投递行的 ID 去重；
  - 乱序头部触发 `misorder` 与检查点 seek。
- `test/cli.test.js`：CLI JSON/文本输出、默认场景、README 数据库声明与 Node 版本说明。

## 与真实数据库的关系

这是一个**验证器/参考实现**：它用确定性内存模型复现游标扇出的一致性问题并验证恢复算法，不包含任何数据库驱动、连接串或网络调用。接入真实系统时，只需让真实分片客户端实现 `MockShard` 的同名接口（`fetch(cursor, { signal, limit })`、`reconnect({ signal, resumeCursor })`、`restart` 语义、`seekAfter(boundary)`），协调器与分析逻辑可以原样复用；场景 JSON 也可由真实链路的事件日志导出。
