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
- 后台整理（consolidate）把每版本一个的小文件折进**固定数量**的 pack 文件；
  保留了 1024 次单页分叉的全部版本后，从仓库根递归清点的文件数仍 ≤ 64。
- 跨进程互斥锁，允许不同进程同时发起保存与回收（串行完成，二者都成功）。
- 进程被 `SIGKILL` 后重开，已确认且未删除的版本仍可用；中断的保存要么完整可见、
  要么完全不可见。
- 整理被 `SIGKILL` 打断后，无需先重跑整理：所有已确认且未删除的版本都能按原编号
  逐字节恢复；已删除的版本不会复活。

## 目录结构

```
disk-snap/
├─ package.json          # 仅脚本与引擎声明，dependencies 为空
├─ src/
│  ├─ storage.ts         # 文件系统层：计量读取 + 崩溃安全的原子写
│  ├─ lock.ts            # 基于 mkdir(O_EXCL) 的跨进程互斥锁（含死锁接管）
│  ├─ store.ts           # pack 存储：把许多小文件折成固定数量的文件
│  ├─ repo.ts            # Snapshot 仓库核心：页表树、版本记录、校验、恢复、GC、整理
│  └─ cli.ts             # 命令行入口
└─ tests/
   ├─ helpers.ts         # 确定性数据生成（所有页互异且非零）
   ├─ snap.test.ts       # 功能测试（保存/分叉/共享/校验/恢复/删除/GC）
   ├─ multi-process.test.ts  # 多进程并发保存+回收、SIGKILL 崩溃恢复
   ├─ gc-reclaim.test.ts # 关库前后已分配字节必须下降
   ├─ bound-a.test.ts    # 上限 1：存储逻辑长度净增 ≤ 2 MiB
   ├─ bound-b.test.ts    # 上限 2：新进程恢复末版读取字节 ≤ 64 KiB
   ├─ consolidate-helpers.ts # 1024 次分叉的共享夹具与期望镜像
   ├─ consolidate.test.ts    # 文件数上限：正常跑完整理后 ≤ 64 个文件
   ├─ consolidate-interrupt.test.ts # 整理中断后重开/重跑：恢复正确且最终 ≤ 64
   └─ workers/           # 被测试以独立进程拉起的脚本
```

## 一分钟上手

不需要 `npm install`（没有任何依赖）。在本目录执行：

```bash
# 运行全部测试，约 37 秒，远低于 80 秒
node --test tests/*.test.ts
# 或只跑整理相关（正常完成 + 中断后重跑），约 10 秒
npm run test:consolidate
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

# 校验 / 恢复 / 删除 / 回收 / 整理 / 统计
node src/cli.ts ./myrepo verify  --version <ID>
node src/cli.ts ./myrepo restore --version <ID> --out image.img
node src/cli.ts ./myrepo delete  --version <ID>
node src/cli.ts ./myrepo gc
node src/cli.ts ./myrepo consolidate [--batch 32] [--rounds N]
node src/cli.ts ./myrepo stats
```

`consolidate` 不带 `--rounds` 时一次折完；带 `--rounds N` 只做 N 个增量批次就返回，
因此可以在后台循环调用、随时被打断。`--batch` 是每批折入的记录数（默认 32）。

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
repo.consolidateAll(32);                              // 折进 pack，文件数有界
repo.consolidateBatch(32);                            // 只做一个增量批次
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
3. **文件数 ≤ 64**（`tests/consolidate.test.ts`）：2 页底稿 + **1024** 次单页替换分叉，
   保留全部版本并停止写入；后台整理完成后，从仓库根**递归**清点，每个指向文件/符号
   链接的目录项算一项，目录本身不计。整理前实测 5128 个文件，整理后 **3** 个文件
   （`PACK.<gen>`、`PACK.index`、`objects/NEXT-ID`），上限 64。每个版本仍可按原编号
   逐字节恢复。

## 后台整理（pack）与文件数上限

保留一条很长分叉链的全部版本时，每页表都是一个小文件，条数随分叉次数线性增长。
`consolidate()`（`src/store.ts`）把这些小文件折进固定数量的文件，字节不变、计数有界：

```
objects/PACK.<gen>   追加写入的记录序列
objects/PACK.index   排序后的定长索引，原子替换发布
```

- 记录：`magic | kind | tag | key u64 | length u32 | payload | sha256(payload)`。
  tag 0 的 key 是对象 id（载荷页或页表页），tag 1 的 key 是版本 id（64 字节版本记录）。
- 先 `fsync` pack 字节，**再**用原子 `rename` 发布索引。索引绝不会引用尚未落盘的字节，
  所以崩溃只留下“旧索引”或“新索引”，不存在半态。
- 每一小批整理都在仓库锁内完成（读完整松散文件 → 追加并 `fsync` → 发布索引 → 才
  `unlink` 松散文件），批次之间释放锁。这样并发进程的保存/删除/恢复只会看到完整状态。
- 线上/离线两条路径都可用：读对象先查 pack，未命中再读松散文件；因此整理进程被
  `SIGKILL` 后，**不必先重跑整理**，已确认版本照样能按原编号逐字节恢复。
- 删除版本会立即从 pack 索引里去掉它的记录（或删松散文件），所以删除不会因中断而
  复活。`gc()` 会把不可达的 pack 记录/松散对象真正释放，并把 pack 重写进新一代。

## 设计取舍

- 选纯文件而非嵌入式 SQLite：题目允许“本地文件或嵌入式 SQLite”，纯文件方案无原生依赖、
  可直接用 `rename` 获得原子提交、可精确计量每次读取字节，且完全离线。
- 计量口径：只有经 `Storage.readFile` 返回的字节计入 `bytesRead`；目录列举与 `exists`
  属于元数据操作不计字节，`stat` 不计字节。每次对象/旁文件/NEXT-ID/版本记录的真实
  读取都经过该计量点。
