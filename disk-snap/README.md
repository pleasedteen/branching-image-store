# disk-snap — 本地磁盘镜像快照仓库

用 TypeScript 编写、运行在 Node.js 上的**纯本地、零外部依赖、零独立服务**的磁盘镜像
快照仓库。供离线构建脚本和命令行使用。数据全部落在普通文件里（不依赖 SQLite 服务端、
不需要编译原生模块）。

- 运行环境：Node.js **>= 22.6**（利用内置的 TypeScript 类型擦除，直接运行 `.ts`，
  无需 `tsc`、无需安装任何 npm 包）。
- 页大小固定 **4 KiB**；镜像按页设置长度、覆盖（overwrite）、清零（clear）。
- 从空白镜像或任意保留版本分叉（fork）；扩出的区域读为零。
- 分叉前后未修改的页通过**共享同一底层对象**存储，不重复占空间。
- 支持版本列出、删除、校验、恢复。
- 删除底稿（祖先）后，保留的后代仍可按各自的长度和内容完整恢复。
- 校验会指出缺失或损坏的**逻辑页**编号；只要目标版本所需页都完好就能恢复。
- 恢复失败绝不留下半成品（先写临时文件，校验通过后再原子改名）。
- 垃圾回收（GC）释放无任何保留版本引用的页载荷与页表。
- 跨进程互斥锁，允许不同进程同时发起保存与回收（串行完成，二者都成功）。
- 进程被 `SIGKILL` 后重开，已确认且未删除的版本仍可用；中断的保存要么完整可见、
  要么完全不可见。
- **增量灾备（DR）**：冻结一份固定底份（1024 页底稿即 4 MiB 原始镜像 + 自描述清单），
  之后所有并发保存/删除只追加到一条带 CRC 分帧的增量日志；每次成功都返回
  `{ seq, offset }` 可恢复位置。仅凭底份 + 日志即可在空仓库还原任一确认位置的
  版本号、父子关系与镜像；接收端分段解析、半条变更不可见，强杀后从更早确认位置
  重送，不漏发、不重复发布。见下文「增量灾备」。

## 目录结构

```
disk-snap/
├─ package.json          # 仅脚本与引擎声明，dependencies 为空
├─ src/
│  ├─ storage.ts         # 文件系统层：计量读取 + 崩溃安全的原子写
│  ├─ lock.ts             # 基于 mkdir(O_EXCL) 的跨进程互斥锁（含死锁接管）
│  ├─ repo.ts             # Snapshot 仓库核心：页表树、版本记录、校验、恢复、GC
│  ├─ dr.ts               # 增量灾备：分帧追加日志、CRC、分段解析、固定底份、空仓重放、检查点
│  └─ cli.ts              # 命令行入口（快照仓库）
│     dr-cli.ts           # 灾备命令行：freeze-base / scan / replay
└─ tests/
   ├─ helpers.ts          # 确定性数据生成（所有页互异且非零）
   ├─ helpers-dr.ts       # DR 场景编排：1024 页底份 + 两支×32 叉、崩溃/续传、预言机
   ├─ acceptance-dr.ts   # ★ 一条验收命令：构建历史→校验 1 MiB→回收源库→逐位置重放→强杀续传
   ├─ snap.test.ts        # 功能测试（保存/分叉/共享/校验/恢复/删除/GC）
   ├─ dr.test.ts          # 灾备测试（分帧/分段/日志恢复/全量历史/空仓重放/强杀续传）
   ├─ multi-process.test.ts  # 多进程并发保存+回收、SIGKILL 崩溃恢复
   ├─ gc-reclaim.test.ts # 关库前后已分配字节必须下降
   ├─ bound-a.test.ts     # 上限 1：存储逻辑长度净增 ≤ 2 MiB
   ├─ bound-b.test.ts     # 上限 2：新进程恢复末版读取字节 ≤ 64 KiB
   └─ workers/            # 被测试以独立进程拉起的脚本
      ├─ worker-concurrent.ts
      ├─ worker-crash.ts
      ├─ worker-restore-meter.ts
      ├─ worker-dr-branch.ts   # 两支并发生产者：每轮保存一个新页并删除本支旧版
      └─ worker-dr-receive.ts  # 分段接收端：半条挂起钩子 + SIGKILL + 检查点续传
```

## 一分钟上手

不需要 `npm install`（没有任何依赖）。在本目录执行：

```bash
# 运行全部测试，约 30 秒，远低于 80 秒
node --test tests/*.test.ts
# 或
npm test
```

### 命令行

```bash
# 初始化（可选：open 时会自动建目录）
node src/cli.ts ./myrepo init

# 从空白镜像保存一个 16 KiB 版本，写入第 0、3 页（页文件不足 4KiB 会零填充）
node src/cli.ts ./myrepo save --length 16384 --set 0=pageA.bin --set 3=small.bin --comment first

# 列出版本
node src/cli.ts ./myrepo list

# 从上一版本分叉：覆盖第 0 页、把第 3 页清零，长度不变
node src/cli.ts ./myrepo save --from <ID> --length 16384 --set 0=rep.bin --zero 3 --comment second

# 校验 / 恢复 / 删除 / 回收 / 统计
node src/cli.ts ./myrepo verify  --version <ID>
node src/cli.ts ./myrepo restore --version <ID> --out image.img
node src/cli.ts ./myrepo delete  --version <ID>
node src/cli.ts ./myrepo gc
node src/cli.ts ./myrepo stats
```

`--no-fsync` 仅供测试加速使用；生产场景保持默认（每次提交 `fsync` + 目录 `fsync`）。

## 编程接口

```ts
import { Snapshot, PAGE_SIZE } from "./src/repo.ts";

const repo = Snapshot.open("./myrepo");              // 打开或创建

const v1 = repo.save({                                // 空白镜像
  length: 4 * PAGE_SIZE,
  edits: [{ page: 0, data: Buffer.alloc(PAGE_SIZE, 7) }],
  comment: "base",
});

const v2 = repo.save({                                // 从 v1 分叉
  fromVersionId: v1.id,
  length: 8 * PAGE_SIZE,                              // 扩出的页读为零
  edits: [
    { page: 0, data: Buffer.alloc(PAGE_SIZE, 9) },    // 覆盖
    { page: 2, data: Buffer.alloc(PAGE_SIZE) },       // 清零（读回全 0）
  ],
});

repo.listVersions();                                  // VersionInfo[]
repo.readPage(v2.id, 5);                              // -> Buffer(4096)，未写为零
repo.verify(v2.id);                                   // { ok, pages, issues:[{logicalPage,kind}] }
repo.restore(v2.id, "./image.img");                   // 校验通过才原子落盘
repo.deleteVersion(v1.id);                            // 删祖先，后代仍可恢复
repo.gc();                                            // 释放无引用对象
repo.stats();                                         // { versions, liveObjects, orphanObjects, payloadBytes }
repo.storage.bytesRead;                               // 计量：本进程向存储层请求读取的字节数
```

### 版本记录（自描述、定长 64 字节）

```
magic(4) | format(1) | levels(1) | reserved(2) | createdAt BE double(8)
length BE u64(8) | rootObject BE u64(8) | parentId 16B(左对齐补零) | comment 16B
```

`levels` 是该版本页表树的实际深度，随记录保存而不是由长度推算——因此镜像缩短后
树仍可被正确遍历。

## 存储模型与共享原理

- `objects/o<id>`：一个对象，要么是 4 KiB 的数据页，要么是 4 KiB 的页表页。
- `objects/o<id>.sha256`：该对象期望的 SHA-256（旁文件，用于损坏检测）。
- `objects/NEXT-ID`：对象 id 分配高水位（只增不减，GC 不回收 id）。
- `versions/<id>.v`：不可变的版本记录。记录落盘是**唯一的原子提交点**。
- 页表是一棵基数树：每个页表页含 512 个小端 8 字节条目，条目值 0 表示“该逻辑页为零”。
- 分叉时只复制被修改路径上的页表页；其余叶子和未改数据页保留相同对象 id，从而共享。
- 数据页不做跨进程内容去重：跨进程缓存的哈希索引在并发 GC 下会失效并可能引用已删除
  对象；跨版本共享完全由页表树的结构共享提供，既安全又满足两个存储上限。

## 崩溃与并发安全性

- **原子提交**：所有对象先以 `临时文件 + fsync + rename + 目录 fsync` 持久化，最后才
  原子发布版本记录。崩溃发生在发布前只留下孤儿对象（下次 GC 清理），绝不会出现半个版本。
- **互斥锁**：`mkdir` 原子创建锁目录；持有者写入 pid/主机名。等待者发现锁主进程已死
  （`kill(pid,0)` 失败）才接管，避免误杀活锁。
- **单调 id**：每次进入保存/回收并持锁后，重新扫描磁盘目录校正 `nextId`，取内存值与
  磁盘最大值的较大者；GC 绝不复用已释放 id，因此并发进程不会互相覆盖对象。
- **恢复原子性**：恢复前先 `verify`；镜像写入同目录临时文件并 `ftruncate` 到精确长度，
  成功才 rename 到目标，任何失败都会清理临时文件，目标路径不会出现半成品，也不会
  静默覆盖已存在文件。

## 两个上限（均由确定性数据验证）

测试数据保证：每组的初始页与替换页**两两互异且非零**；每次从上一版分叉只替换一页；
保留所有版本。

1. **存储增长 ≤ 2 MiB**（`tests/bound-a.test.ts`）：8192 页底稿 + 128 次单页替换分叉，
   关库后仓库所有文件（索引、载荷、旁文件、版本记录）的**逻辑长度合计净增**实测
   **≈ 1.53 MiB**，上限 2 MiB。
2. **恢复读放大 ≤ 64 KiB**（`tests/bound-b.test.ts`）：2 页底稿 + 4096 次单页替换分叉；
   从**全新进程**打开仓库到恢复末版结束，向存储层请求读取的字节数（命中 OS 缓存同样
   计数，旁文件也计入）实测 **≈ 48.4 KiB**，上限 64 KiB。

## 增量灾备：固定底份 + 追加日志（DR）

离线构建机的源库可能被回收。灾备层只依赖两样东西，且都落在普通文件里、零外部服务：

1. **一份固定底份** `dr-base/`：`base.img`（底稿原始镜像，场景中为 1024×4 KiB = 4 MiB，
   SHA-256 校验）+ `base.meta.json`（底版的原始 16 位版本号、长度、树深、时间戳、注释、哈希）。
   底份冻结后永不改写。
2. **一条追加日志** `dr-log/log.bin`：自分帧、带 CRC-32 的变更流。每次成功的
   保存/删除追加恰好一帧，并向调用方返回可恢复位置 `Position { seq, offset }`
   （`seq` 从 1 连续；`offset` 是该帧结束后的日志字节偏移，可直接定位重送点）。

帧布局：`magic "DSDR" | format=1 | type(1=save/2=delete) | seq u64LE | payloadLen u32LE
| crc32 u32LE | payload`。SAVE 载荷内嵌原始版本号/父版本号（各 8 原始字节）、长度、
树深、时间戳、注释，以及若干 `(逻辑页号 u32 + 4096 字节)` 编辑；DELETE 载荷只有被删
版本号。因此日志是**逻辑操作流**：重放时按原父子关系用仓库自身的分叉/树复制机制重建，
版本号与镜像逐字节还原。

### ★ 验收命令（约 5–6 秒，预算 80 秒）

```bash
cd /workspace/disk-snap
node tests/acceptance-dr.ts        # 或 npm run accept:dr
# 也可从任意目录用绝对路径：node /workspace/disk-snap/tests/acceptance-dr.ts
```

该命令在临时目录（可用 `DR_ACCEPT_DIR=/path` 指定，报告写入 `<dir>/accept-report.json`）
中一次性完成并逐项断言：

- 用 **1024 个两两互异、逐字节非零的页**（确定性 `makePage(0..1023)`）构建底稿并冻结底份；
- 拉起**两个独立进程** `worker-dr-branch.ts A|B` 并发执行：各从底份连续分叉 **32 次**，
  每次只换一个全新互异非零页（A 用种子 10_000_001..32、步长 97；B 用 20_000_001..32、
  步长 89、落在第二个 512 页叶区），随后删除本支上一版（第 1 轮删除共享底版，
  两个进程用一次性就绪屏障保证两支的首叉都已提交后才删共享底版，删除幂等）；
- 共 128 次成功操作 = 64 save + 64 delete，返回的 `seq/offset` 与磁盘帧边界一一对应、
  seq 恰为 1..128；并校验 1024 底页与 64 替换页全部互异且非零；
- **完整增量日志实测 268 270 B（262.0 KiB）≤ 1 MiB**（约为上限的 1/4）；
- `rm -rf` 回收源库后，仅用 `dr-base/` + `log.bin` 在**全新空仓库**重放
  `seq = 0,1,32,64,96,128` 等确认位置：版本号集合、父链、元数据、每个变更页全部一致；
  末位 A32/B32 两个支尖各恢复完整 4 MiB 镜像，与独立预言机逐字节相同；
- 分段接收端以 64 B 段长拉取，在某条 SAVE 帧只收到头部+少量载荷时打印 `half` 并挂起，
  父进程随即 **SIGKILL**；断言接收端检查点停在 `target-1`、已发布仓库只含上一完整位置的
  版本集合且全部 verify 通过；重启接收端并**从更早的确认位置 `checkpoint.seq`（含一帧重叠）**
  以 257 B 段长重送，最终恰为两个支尖、镜像正确；再用一个全新接收端整段重收（无漏发）
  以及对已发布副本重放末帧（无重复发布）双重验证幂等；
- 打印各阶段耗时与总耗时，超过 80 s 或任一数值闸门失败则退出码非 0。

最近一次实测：总耗时 **≈ 5.4 s**（其中底份 0.5 s、并发历史 0.5 s、7 个空仓重放探针
2.2 s、强杀续传 1.8 s）。

### 命令行

```bash
# 把源仓库的某个已确认版本冻结为固定底份
node src/dr-cli.ts freeze-base ./source-repo <baseVersionId> ./dr-base

# 查看增量日志的全部位置/记录（--json 输出机器可读）
node src/dr-cli.ts scan --log ./dr-log/log.bin
node src/dr-cli.ts scan --log ./dr-log/log.bin --json

# 只用底份 + 日志，在空仓库还原到任一确认位置（--seq 0 = 仅底份；省略 = 全程）
node src/dr-cli.ts replay --base ./dr-base --log ./dr-log/log.bin --out ./restored-repo [--seq 128]
# 之后即可用既有 CLI 验收：
node src/cli.ts ./restored-repo list
node src/cli.ts ./restored-repo verify --version <A32-id>
node src/cli.ts ./restored-repo restore --version <A32-id> --out a32.img
```

### 编程接口（`src/dr.ts`）

```ts
import { Snapshot } from "./src/repo.ts";
import { DrProducer, DrJournal, DrBase, replayHistory, FrameParser } from "./src/dr.ts";

const source = Snapshot.open("./source-repo", { durable: false });
const dr = new DrProducer("./dr-log", source);          // 内部持有跨进程日志锁
const { info, position } = dr.save({                    // 保存：源库提交 + 追加一帧
  fromVersionId: baseId, length: 4096 * 1024,
  edits: [{ page: 7, data: newPage }], comment: "A1",
});
console.log(position);                                   // { seq: 3, offset: 12573 } 可恢复位置
dr.delete(prevTipId);                                    // 删除同样追加一帧、返回位置（幂等）

// 源库已回收：仅凭底份 + 日志在空仓库还原任意确认位置
const restored = replayHistory({
  baseDir: "./dr-base", logPath: "./dr-log/log.bin",
  outRepoDir: "./empty-repo", seq: 64,                   // 任一确认位置；0=仅底份
});
const atPosition = restored.repo.listVersions();       // 该确认位置存在的全部版本
const tipAtPosition = atPosition[atPosition.length - 1];
restored.repo.verify(tipAtPosition.id);
restored.repo.restore(tipAtPosition.id, "./position-64.img"); // 精确镜像落盘

// 分段接收：任意字节块喂入解析器，完整且 CRC 正确才产出记录
const parser = new FrameParser();                        // 续传时可传起始绝对偏移
parser.feed(chunk);
for (;;) {
  const peek = parser.next();
  if (peek.status === "ok") { applyRecord(replicaRepo, peek.record); saveCheckpoint(dir, {seq: peek.record.seq, offset: peek.record.offset, updatedAt: Date.now()}); }
  else if (peek.status === "need-more") { /* 半条变更：对外仍只可见上一检查点 */ break; }
  else throw new Error(peek.reason);
}
```

### 崩溃与 Exactly-Once 语义

- **半条不可见**：帧有定长头 + 长度 + CRC；`FrameParser` 在整帧到齐且 CRC 通过前不产出记录，
  接收端不会把半条变更写入版本仓库，检查点也不前进。
- **强杀恢复**：接收端每应用一帧（版本记录原子改名是提交点）后原子写
  `dr-receiver-state.json`。被 SIGKILL 后重启，可按检查点或显式 `--from-seq P`
  从更早的帧边界重送（`DrJournal.findStartOffset` / `findFrameStartOffset` 定位字节偏移，
  段长可任意）。
- **不漏不重**：重放的 SAVE 一律使用日志里的原始 16 位版本号发布到
  `versions/<id>.v`（`Snapshot.save({ fixedId, createdAt })`），重复投递同一帧只是
  用同一 id 原子重写同一版本记录（内部对象 id 会新建，孤儿对象由既有 GC 回收）；
  DELETE 幂等（记录不存在即跳过）。因此任意重叠重送后版本集合与镜像都收敛到同一状态，
  不会出现重复版本号。
- **生产者侧尾损修复**：日志追加持 `mkdir` 跨进程锁并分配连续 seq；若生产者在追加途中
  被 kill，下一个持锁者先把尾部不完整/CRC 坏帧截断（只清 torn tail），再续号追加。

灾备测试见 `tests/dr.test.ts`（`node --test tests/dr.test.ts`，约 7 秒），
端到端验收即上面的 `tests/acceptance-dr.ts`。

## 设计取舍

- 选纯文件而非嵌入式 SQLite：题目允许“本地文件或嵌入式 SQLite”，纯文件方案无原生依赖、
  可直接用 `rename` 获得原子提交、可精确计量每次读取字节，且完全离线。
- 计量口径：只有经 `Storage.readFile` 返回的字节计入 `bytesRead`；目录列举与 `exists`
  属于元数据操作不计字节，`stat` 不计字节。每次对象/旁文件/NEXT-ID/版本记录的真实
  读取都经过该计量点。
