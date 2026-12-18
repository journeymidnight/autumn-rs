# autumn-fuse Architecture Guide

## Purpose

内核挂载：把 `fs/` 文件树挂成 POSIX 文件系统。文件系统本身（布局、命名空间、读写路径、
会话）在 `autumn-fs`，见 `crates/fs/CLAUDE.md`；本 crate 只有挂载才需要的部分，是整个
仓库唯一依赖 fuser / libfuse 的 crate。

设计借鉴 3FS (DeepSeek/3FS) 的高性能 FUSE 模式：**每 inode 1MB 级写缓冲 + 延迟刷写、
周期异步 sync、内核 attr/entry 缓存、元数据/数据路径分离**。3FS 的共享内存 I/O Ring 与
三级优先级 worker 未采纳（autumn 用 channel 桥接足够）。

## 模块职责

| 文件 | 职责 |
|------|------|
| `main.rs` | 二进制入口 + CLI；compio 线程把请求路由到分片 |
| `attr.rs` | **唯一的 core→fuser 转换点**：`inode_to_attr` / `dt_to_filetype` |
| `bridge.rs` | `FsRequest` enum、FUSE↔compio channel 桥接、`Reply`（一次性回复）与 `Deadlines`（超时线程）|
| `shard.rs` | 请求分片：路由、每片一个 `FsState` 的串行循环、按名字操作的转发、周期 sync |
| `ops.rs` | `fuser::Filesystem` trait 实现（readdir 在 reply 边界做 DT_*→FileType）|
| `dispatch.rs` | compio 侧派发循环（lookup/mkdir 在此转 FileAttr；lease 三方法 `pub use` 自 `autumn_fs::lease_tasks`）|
| `read_pool.rs` | 读 I/O 线程池（N 个独立 compio runtime + 各自的 ClusterClient；`ReadJob` 载 `fuser::ReplyData` 跨线程）|
| `prefetch.rs` | 守护进程预读：派发线程上的顺序检测（`Detector`）+ 读线程共享的预取块缓存（`PrefetchCache`）|
| `deleg.rs` | 目录委托（`--dir-delegation`）：被委托目录的名字集合、路由、申请 / 归还 / 召回 |
| `local.rs` | 被委托目录的本地改动：CREATE / UNLINK / 同目录 RENAME 本地答，新文件在内存里直到批写出（`autumn_fs::batch`）|
| `file_lock` 的挂载侧 | `ops.rs::setlk` + `dispatch::set_lk`（表与租约都在 `autumn-fs`）|
| `inval.rs` | 内核缓存失效线程（`autumn-fuse-inval`：`inval_inode` 在这里发，结果回派发 runtime 记 sticky 集）|

不变量：新的 core→fuser 转换一律进 `attr.rs`；文件系统逻辑一律进 `autumn-fs`，不在
这里另写一份（挂载、S3 网关、Python 绑定必须读写同一份格式）。


## 架构

```
┌─────────────────────────────────────────────────┐
│              应用程序 (ls, cat, cp, ...)          │
└────────────────────┬────────────────────────────┘
                     │ POSIX syscalls
┌────────────────────▼────────────────────────────┐
│              Linux FUSE (kernel)                 │
│   attr_timeout=30s, entry_timeout=30s            │
└────────────────────┬────────────────────────────┘
                     │ /dev/fuse
┌────────────────────▼────────────────────────────┐
│           autumn-fuse daemon                      │
│  ┌─────────┐   futures mpsc  ┌───────────────┐   │
│  │ fuser   │──req + Reply──>│ compio thread  │   │
│  │ session │                │ N shards       │   │
│  └─────────┘   Reply 直接答内核 └───────────────┘   │
│  写缓冲 (64MiB/inode) | inode 缓存 | 周期 sync    │
└────────────────────┬────────────────────────────┘
                     │ autumn-rpc (binary RPC)
┌────────────────────▼────────────────────────────┐
│         PartitionServer (KV 层)                   │
│         Put / Get / Delete / Range               │
└──────────────────────────────────────────────────┘
```

### FUSE 线程 ↔ compio 桥接：回调不等回复

`fuser` 0.15 的 `Session::run` 只有一个线程读 `/dev/fuse`、调回调。`ClusterClient`
（`Rc<RpcClient>`）是 `!Send`，所以请求经 futures mpsc 送到 compio 线程。**回调不等
回复**：每个 `FsRequest` 带一个 `bridge::Reply`，里面是把结果转成内核应答的闭包（fuser 的
`Reply*` 都是 `Send`），谁拿到结果谁答，回调发完就回去读下一个请求。以前除 READ 外
每个回调都阻塞在 `call_sync` 上等回复，读 `/dev/fuse` 的那个线程因此一次只有一个请求在
途——就算派发并发了，内核也送不进第二个请求。只剩 INIT 还走 `call_sync`（fuser 用回调
的返回值答它）。

`Reply` 是一次性的：`send`、超时、被丢弃三者谁先到谁答，后来的什么也不做。
- **超时仍然有界**（`--reply-timeout-secs`）：`Deadlines` 在独立线程 `autumn-fuse-deadline`
  上（每 100 ms 看一次队头，答 EIO 在锁外，不挡会话线程入队），到点答 EIO——compio 线程卡死也挡不住它（FUSE 没有超时，没人答的请求让调用方永远 D）。
  所有请求超时相同，队列天然按截止时间排序；已答的从队头直接出队，不等到点，所以队列长度
  ≈ 在途请求数 + 最老一个慢请求之后到达的那些。超时只答内核，不取消处理：请求照旧执行完
  （与以前 `call_sync` 超时后派发线程继续执行同一语义）。
- **被丢弃 = 立即 EIO**：分片已停、channel 关闭时请求被丢，`Drop` 答 EIO，不等 30 s——
  与以前 std channel 断开时 `call_sync` 立即报错相同。
- READ 仍是原来的 `ReplyData` 直传路径（读池执行、自带超时），不经 `Deadlines`；排队与
  `read::prepare` 不在超时内（与改动前相同）。
- 超时只答内核：一个超时后才完成的 CREATE / OPEN 仍会留下租约、`open_count` 和 `open_here` 的计数，内核却没有
  对应的 fd（与改动前 `call_sync` 超时相同）；这个文件之后被本挂载删掉时，数据要到重新挂载才回收。
- **信号屏蔽必须在建任何线程之前**（`main.rs`，在 `AutumnFs::new` 启动超时线程之前）：漏屏蔽的
  线程会以 SIGTERM 的默认动作杀掉进程，不走 `shutdown_on_signal`，碰上在途的失效通知就留僵尸。
  第一版就这样漏了，`scripts/fuse_inval_deadlock.sh` 第 5 轮抓到；脚本现在每轮还检查日志里有
  处理线程那一行，漏屏蔽的构建第 1 轮必红。

### 请求分片（`shard.rs`，`--meta-shards`，默认 16）

**为什么**：以前 compio 线程对每个请求 await 到底再取下一个（只有读的 execute 派出去），
整个挂载点一次一个请求。小文件每个要串十几次后端往返（`cp -a` 一个文件约 6 次 PS 写、
7 次 PS 读、2 次 etcd 写），所以单挂载 files/s = 1 / 这条链的总延迟，加进程数没用；读请求还
排在别人的 flush 后面。现场报告 600 个 260 KB 文件 17 files/s、32 并发读也是 17 files/s。

**形状**：N 个分片，每片一个完整 `FsState`（`FsState::shard`）+ 一个串行循环，全在
compio 线程上（瓶颈是往返延迟不是 CPU：8 写者时 compio 线程 CPU 约 20%）。分片内仍一次一个
请求，所以 `autumn-fs` 的所有 `&mut FsState` 代码、drain 漏斗、lease 簿记一个字没改。
- **每个 inode 只属于一个分片**（`autumn_fs::state::ino_shard` = `ino % N`），按 ino 的请求
  只去它的归属分片，于是同一 inode 的请求保持到达顺序，它的缓存、写缓冲、open/lookup 计数只在
  一处。跨分片共享的只有按 inode 键的表（`held_leases`、`dir_leases`、`dir_pins`、`meta_invalidated`、
  `notify_inval_failed`、`unlinked_open`、`open_here`）和 client / lease 身份——每个 inode 只被它的归属分片
  碰，所以共享无竞争（目录租约槽例外：父目录的 `held_leases` 槽被各个名字分片读写，单线程、
  借用不跨 await，无害）；lease 后台任务只起一份。其余都是集群里的、只靠 CAS 改的状态：分片之间
  就像同一棵树上的两个挂载（目录 inode 上只有目录租约，不说明属性，缓存不可信，每次读 KV）。
- **等租约会占住分片**：申请租约遇到要等的情况（强制抢占的宽限、分区重开后的宽限、等数据分区
  作废确认、分区冻结）在客户端 RPC 超时内等，等的时候这个分片的其他请求排在后面；文件租约的冲突仍立即
  EBUSY。目录租约的冲突（别的客户端在删这个目录、或 rmdir 等别人的 DIR_MUTATE）也在 RPC 超时内
  等，同样占住分片（fs CLAUDE.md "Directory leases"）。按设计接受（推断，未测量对其他 inode 的影响）。
- **按名字的请求**（LOOKUP / CREATE / MKDIR / SYMLINK / UNLINK / RMDIR / RENAME）去
  `name_shard(父, 名)`（FNV-1a，同一目录的名字摊开）。CREATE 在那里分配**本片拥有的** ino
  （`meta::alloc_inode` 跳过别片的号，每次从树的计数器 `[0x04]next_inode` 取 N 倍批量），所以本挂载建的文件，之后
  按名字的请求直接落在归属分片上。否则解析名字后把属于 inode 的那部分**只入队**转给归属分片：
  LOOKUP 的后半（`LookupInode`：属性 + lookup 计数）、UNLINK（链接数与数据回收属于 inode）、
  RENAME 覆盖已有文件（被替换者少一个链接）。没有分片会等另一个分片，所以没有死锁。UNLINK
  把解析时读到的目录项一起带过去（`dir::unlink_read`），不多读一次；RENAME 在 `dir::rename`
  里会再读目标，所以分片模式下每个 RENAME 多一次读。RMDIR 不转发（目录没有分片私有状态要维护）。
  已知边界：名字在解析和 CAS 之间被**另一个挂载**改掉时，重试循环会在当前分片上处理新的 inode
  （与两个挂载并发改同一名字的结果同类；本挂载的内核对同一目录的改动是串行的，碰不到）。
- Init、Statfs 去分片 0；Destroy 发给所有分片，各自 flush 脏 inode 后退出，`Shards::join` 等齐
  （分片互相持有对方的队列，只有 Destroy 能让它们停；bridge 通道关闭时 main 也补发 Destroy）。
  周期 sync 每片 flush 自己的脏 inode，并写出本片委托目录里开着写的新文件（见「目录委托」）。
- **全挂载清扫（墓碑、segment 垃圾）由分片 0 扫，每个 inode 转给它的归属分片回收**
  （`FsRequest::Sweep`）。清扫先看本挂载没打开它，再拿 EXCLUSIVE 租约回收；而租约所在分区不把同一
  客户端当冲突，本挂载的 Open 照样批、清扫最后的 release 还会放掉 Open 刚拿到的写租约。单派发线程
  时整段清扫与该 inode 的请求天然互斥；分片后若在分片 0 上内联执行，归属分片上的 Open/写/flush 可以
  插进中间（评审发现：segment 垃圾回收删掉新写的对象、墓碑回收删掉经缓存 dentry 重开的文件）。
  转发后两件事都回到原样，回收清的缓存也落在正确的分片上。挂载 Init 时的那次清扫仍在分片 0 内联：
  INIT 应答之前内核不发别的请求。
- 一个分片任务 panic：它的队列关闭，发往它的请求被丢弃、即刻 EIO，其余分片照常；它的脏数据丢失
  （以前整个派发线程一起死）。
- **代价**：同一分片内仍串行（N 越大碰撞越少）；每个分片第一次在某目录下建文件要读一次父 inode
  （`known_dirs` 每片一份），每秒每片最多一次目录 mtime CAS；`segment_pages` 缓存每片一份。

**实测**（本机 loopback TCP、3 EN、260 KB 文件；HEAD = 改动前）：
| 负载 | HEAD | 分片 |
|---|---|---|
| 16 写者 / 1 挂载 | 289 / 349 files/s | 689 / 776 |
| 16 写者 / 4 挂载 | 551 / 520 | 724 / 725 |
| 8 写者 / 1 挂载 | 379 | 566 |
| 32 并发冷读 600 文件，单独 | 327 ms | 314 ms |
| 同上，旁边 8 写者（同一挂载） | 2391 / 2832 / 2125 ms | 694 / 1411 / 1116 ms |
| 8 进程并发删 1200 文件 | 548 files/s | 1070 |
| 单进程 `cp -a` 600（交替三轮） | 252 / 233 / 307 | 268 / 350 / 302 |

**上表测的集群里 fs 只有一个分区**（`cluster.sh` 建 fs 不切分；所有文件的元数据和数据挤在一个 P-log
线程上，每批约 2 个操作），16 写者时"一个挂载 = 四个挂载"是那一个分区到顶，不是后端的上限，结论作废。
fs 切成 13 个分区（`namespace-create --name fs --parts 6`，12 个切点）重测：64 写者 1 挂载 1253 / 1350
files/s、`--meta-shards 64` 1458 / 1745、4 挂载 2217 / 2278；16 写者 1 挂载 1027 / 1067、4 挂载 1312 /
1309。单挂载仍有上限，原因没定位：守护进程侧 WRITE 的处理只要 0.14 ms、从收到到回复却要 6 ms（排在同分片
别的请求后面）；客户端看到的一次 PS 写约 2.4 ms、PS 自计（从挑中一批算起）0.8 ms；compio 线程忙 49%、不等
CPU；每地址 4 条连接、PS 准入 16→64、发送窗口 3→不限各自都不动它。单进程不受分片影响（链没变短；缩短它是
另一项改动）。读旁边有写者时仍比单独慢：读写分到两个
挂载（守护进程完全不参与）也是 355 / 943 ms，剩下的是后端排队；分片数 16 / 64 / 256 三轮
中位 1383 / 997 / 881 ms，波动（同配置 388–1402）盖过了差别，默认留 16。

守卫：`crates/manager/tests/fuse_shard_concurrency.rs`（`test_stall` 失败点卡住 A 的 GETATTR，
另一分片上 B 的必须答；同一测试里单分片为对照，B 必须等——证明失败点真卡住了 A）；
`fuse_shard_forwarding.rs`：卡住 X 的归属分片时，分片 0 两轮清扫后 X 的墓碑必须还在、放开后由
归属分片回收（消融：在分片 0 内联回收 → 红）；改名后按名字 LOOKUP、打开状态下 UNLINK（最后一次
close 回收）、RENAME 覆盖别片拥有的文件。`bridge.rs::reply_tests` 钉 `Reply` 的一次性语义。

### 每个小文件的串行往返

单进程写小文件的速度 = 1 / 每个文件串行往返的总延迟，分片帮不上。逐次调用实测（本机，客户端
KV/租约入口逐个打点）后砍掉的几步，每条都不改持久化语义：
- **SETATTR 随 close 落盘**（`meta::set_attr`）：本挂载开着写 fd（持写租约、未撤销）且不改
  size 时，utimens / chmod / chown 只改缓存 meta、标脏、记写租约 epoch，由下一次 flush（close
  的 FLUSH 或 fsync）一起写；`cp -a` 每个文件省一读一写。改 size 的 SETATTR 不延迟（`O_TRUNC` 的
  那次可能只持本请求的临时租约）；没有写 fd 时立即写，且把这次的改动（增量）套在 CAS 循环里读到的
  **存储值**上，而不是先读出的副本上——目录的副本来自最长一个 TTL 前的缓存，整份写回会把别的挂载
  刚做的 chmod 改回去（评审发现，`a_directory_chown_keeps_another_mount_s_chmod` 在旧写法上红）。
  别的挂载在 close 后看到，与字节同。
- **CREATE 的写租约与建文件并行**（`dir::create_at` 由调用方先 `alloc_inode`，`futures::join!`
  建 inode + 公开名字 与 acquire）：租约是 inode 所在分区的一条日志记录，与两次 PS 写互不依赖（新 inode
  没人能问）。名字仍可能早于租约公开，与以前相同。创建失败而租约已批 → 释放。
- **新文件的 extent 表已知为空**：Create 时 `extents: Some(vec![])`，第一次 flush 不再 range 扫。
- **CAS 基准用上次看到的字节**（`FsState::stored_inodes`，每片最多 4096 条、单条 ≤1 KiB，满了清空）：
  `put_inode` 第一次 compare-and-set 不先读；别处改过则 CAS 失败、照旧读了再试。过期的猜测**不走**
  "与存储字节相同就不写"的捷径——那会把别的挂载的改动当成已一致、吞掉本次的写（`fuse_meta_cache.rs`
  消融即红）。`change_links` **不用**猜测：它结算"结果未知"要靠发送时是当前值的字节，猜测过期时会把
  该重试的情形判成错误（评审发现），而那里保护的是"链接数别减两次"。
- **目录属性短 TTL 缓存**（`--dir-attr-ttl-ms`，默认 1000，跨分片共享）：目录没有租约，以前每个
  GETATTR 都读 KV，而内核每次在目录里 CREATE 后都会再问一次父目录。本挂载对目录的每次写（`cas_dir`、
  `put_inode`——目录的 chmod/chown/utimens，评审发现漏了它：权限检查按旧值走 30 s）成功后都更新缓存，
  立即可见；读回的值只在缓存里没有比这次读更晚的条目时才放进去（跨分片并发时旧读不盖新写）。别的挂载
  的改动最多晚一个 TTL（内核本身也缓存 30 s）。目录 mtime 的"每秒最多一次"因此按挂载算，且直接看缓存。
  `cas_dir` 用缓存字节作基准输了**再读一次重试**：输给猜测不说明有更晚的改动落地，而 `touch_dir_mtime`
  只试一次（评审发现：否则 mtime 这一秒的更新直接丢）。
- **UNLINK 先回复、后回收数据**：名字删掉、链接数减掉、墓碑写下即回复；回收（三次 EXCLUSIVE 租约、
  删 extent / inode / 墓碑）经 `FsState::reclaim_later` 作为 `Sweep` 排到归属分片上。墓碑本来就是
  这件事崩溃后的重放依据，所以没有新的丢失窗口；只是空间晚一点回收。覆盖式 RENAME 同理。回收与前台
  请求排同一个分片队列：大批 `rm -r` 之后紧跟着落到这些分片上的请求会排在回收后面。
- 延迟的属性与未落盘的数据同命运：写租约在 flush 前被撤销，flush 被围栏拒绝时一起丢掉（应用在 close /
  fsync 拿到 EIO）。

实测（本机 loopback、3 EN，PS 计数器，每文件）：`cp -a` 4.0 读 → 1.2 读（写 5 → 5，客户端实际 4 次
写：inode、目录项、数据、inode CAS）；`rm` 5 读 → 2 读（`change_links` 恢复先读之前测的，现在多 1 次）；单进程 `cp -a` 600 个文件交替三轮 365 / 331 /
273 → 424 / 417 / 407 files/s，`rm -r` 739 / 574 / 457 → 970 / 659 / 531（fs 单分区的集群；fs 13 个
分区时 `cp -a` 375 / 401 / 415 → 495 / 458 / 452，`rm -r` 781 / 814 / 805 → 1558 / 1669 / 1440）。守卫：
`fuse_setattr_deferred.rs`（消融：不延迟 → 红；创建失败不还租约 → 红）、`fuse_meta_cache.rs`
（自己的改动立即可见，消融 `cas_dir` 不更新缓存 → 红；目录 chmod 立即可见，消融 `put_inode` 不更新缓存
→ 红；过期缓存下 mtime 仍前移，消融不重试 → 红；过期基准，消融捷径 → 红；chown 不改回别人的 chmod，
消融整份写回 → 红）、`fuse_shard_forwarding.rs`
（UNLINK 回复时数据仍在、随后回收，消融内联回收 → 红）。

### write-behind（`--write-behind`，默认关）

close 不等持久化：分片对符合条件的 FLUSH（本挂载持写租约且有写 fd、有缓冲或脏状态、没有在途的
流水线 flush、没有待报的错误）立即回复，把 inode 放进本分片的写回队列（`shard.rs::WriteBehind`）；
随后的 RELEASE 也立即回复，排在批后执行。写租约一直持到落盘，别的写者拿不到这个文件。批在这些时候
写出：满 `--write-behind-files`（64）个文件或 `--write-behind-bytes`（64 MiB）、第一个文件等满
`--write-behind-delay-ms`（2 ms）、有按 inode 指向队列里文件的请求（读、再打开、fsync、从别的分片转来
的 unlink/rename……都先写出；在归属分片上直接执行的 unlink 不必：租约还在，它进 `unlinked_open`，回收排在
被推迟的 RELEASE 里、写出之后）、周期 sync、Destroy（数据和 RELEASE 一起，租约随之释放）。写出走 `write::flush_many`：只追加在
已知 extent 之后的文件（新文件的全部内容）数据合成一次 `put_many_leased`——每个条目带**各自文件的**
租约（线上 `BatchPutOp` 本来就有 `lease_name`/`lease_epoch`，只是 SDK 以前整批一个），被撤销的
那个文件单独被拒，同批其他文件照常落盘；inode CAS 用上次看到的字节一波并发，输了的再走 `flush_inode`；
其余（分段/条带文件、extent 未知、要读改写）逐个 `flush_inode`。失败照常粘在 inode 上，下次 fsync 报。
代价：已 close 未写出的文件在守护进程或主机崩溃时丢失；写错误由下一次 fsync 或这个文件的下一次 close
报出（出过错的文件不再进队列，close 走同步 FLUSH）；排队期间写租约被撤销（强制抢占的 5 s 宽限、分片卡住
超过宽限）时数据被分区拒绝而丢弃；写出前别的挂载打开可能读到旧内容，以写方式打开拿到 EBUSY。
已知代价（推断，未测）：一批的 RELEASE 在写出后逐个执行，每个一次租约所在分区的往返，期间同分片的其他请求排在
后面；实测单写者的批通常只有一个文件。

实测（本机，同一集群交替）：单进程 `cp -a` 600×260 KB，关 475 / 488 / 485 → 开 541 / 565 / 552 files/s；
8 写者 799 / 761 → 893 / 906；32 写者 1042 / 1044 → 1071 / 1038（不变）。收益小的原因（strace 每文件）：
close 1.48 → 0.03 ms，但下一个文件的 CREATE 0.38 → 1.39 ms——后端的写一样多，只是从 close 挪到了下一个
文件的 inode / 目录项写上：PS 每个分区的日志一次提交一批，后来的写排在前一批后面。单进程写者是批里通常
只有一个文件（文件分散在 16 个分片上，每片 2 ms 内只来一个）。多写者时撞上同一道单挂载上限。**以上是在 fs 单分区的集群上测的**；
fs 13 个分区时单进程 `cp -a` 600 个文件（交替三轮）：分片提交版 375 / 401 / 415 → 本节之前（往返缩减后）
495 / 458 / 452 → write-behind 651 / 635 / 669 files/s——下一个文件的写多半落在别的分区，不再排在前一个
文件的落盘后面。

守卫：`crates/manager/tests/fuse_write_behind.rs`（close 回复时数据还没写、随后写出，消融不延迟 → 红；
fsync 回复时已持久；Destroy 写出队列并执行 RELEASE，消融 Destroy 不先写出 → 租约冲突红；同批每个文件
各自围栏，消融整批一个租约 → 另一文件被拒红）。

## 目录委托（`deleg.rs`，`--dir-delegation`，默认开）

用户 2026-12-07 定为默认开（单进程目标 3000–6000 files/s 未达，`cp -a` ~1300–1500；理由与实测见下）。
`--dir-delegation false` 关掉。测非委托路径的测试（`fuse_write_behind`、`fuse_shard_forwarding`、`fuse_shard_concurrency`）显式关它：
委托开时根目录改 3 次就被委托，按 inode 分片转发和 write-behind 就不走了。

设计见 fs 目录委托设计页第 5–7 节（PS 侧模式见 partition-server CLAUDE.md "Leases issued by this
partition"）。名字查询本地答；文件的 CREATE / UNLINK / 同目录 RENAME 和 MKDIR 本地答、批量写出（`local.rs`）；
SYMLINK、RMDIR、LINK、跨目录与涉及目录的 RENAME 仍同步写；丢了委托、改动没写出时按 Linux 写回错误的方式报给应用；
够不到目录所在分区时不再从内存答，请求等。

- **何时委托**：`Shards::send` 路由时数改名字的请求（CREATE / MKDIR / SYMLINK / UNLINK / RMDIR、同目录
  RENAME），同一目录 1 s 内第 3 个就把它标成"申请中"。被召回过的目录在
  `--lease-deleg-contended-ms`（分区侧，30 s）内谁都申请不到（partition-server CLAUDE.md "Leases issued by this
  partition"）：几个挂载轮流改一个目录时，委托以前在它们之间来回交接，每次 0.2–1 s。实测 4 挂载各在同一父目录下现建子目录
  852 → 1054 / 1764 / 2239 files/s（三轮；关委托 1268，波动大：三轮都高于 852，两轮高于关委托）；预先建好目录
  2926 / 4030 / 4364、`cp -a` 1249 / 1344 / 1467、1 挂载 8 写者 2293 / 1688 / 1713、两个挂载轮流写一个目录
  171 / 174 / 187（基本不变：它每轮都换写者，窗口一过又交接）。从这一刻起这个目录的按名字请求（LOOKUP、上面这些）
  都路由到目录自己的分片（`ino_shard(dir)`）；READDIR 本来就按目录 ino 路由到那里。
- **先等别的分片**：一个独立任务（不在分片上，否则两个分片同时申请会互等 `Barrier`，各卡到超时）向每个
  分片发两轮 `Barrier`、等它们答完：标记之前路由到别处的请求，连同它们转给另一个分片的那一半（UNLINK /
  RENAME 的归属分片部分，所以两轮），都已执行。然后才把 `Delegate` 排到目录的分片上。
- **`Delegate`**：申请 DIR_DELEG（不等：被拒就退避；`SettleFirst` 先 `dir_lease::settle` 再问一次），
  授予后槽位进 `held_leases`（心跳续期），`dir::all_children` 读出全部名字（超过 65536 个或读失败就还回去）。
  申请中各分片完成的改动（转给归属分片的那一半、按 inode 路由的 LINK）只记名字；读完全部名字后再逐个按存储
  读一遍这些名字，直到日志空了才装上集合（授予后只有本挂载写，读到的就是对的；记下的值会过时：授予前落地、
  授予后才记下的改动，别的客户端可能已在其间改过它，按记下的值重放会让名字复活或消失）。申请期间被放弃（跨目录 RENAME 碰到它、改动结果不明）的，授予直接还回去。
- **持有时**：LOOKUP 和 READDIR 从集合答（`LOCAL_ANSWERS` 计数），答之前先看槽位还是未撤销的 DIR_DELEG
  （同一客户端拿 EXCLUSIVE 会悄悄换掉它：rmdir、覆盖目录的 rename、结算）；UNLINK、RENAME 的目录项读也从
  集合取。改名字的请求仍走同步路径，写带委托的 version（`dir_lease::held` 认 DIR_DELEG 槽），成功后更新
  集合，包括在 inode 归属分片上完成的那一半（`UnlinkOwned` / `RenameOwned`：表在各分片间共享，同一线程、
  借用不跨 await，更新在回复内核之前）；确定没写（`dir_lease::not_written`）就不动；其他任何错误都丢掉集合
  并归还——错误文本说不清是否已写（"not found" 一类的子串会把写后的失败映射成 ENOENT：悬空名字的 UNLINK 删了
  名字才发现 inode 没了），代价是 rmdir 非空目录之类的失败也会归还（并退避，不会每改 3 次就重扫一遍）。
  RENAME 成功后按存储读一次两个名字（只在目录被委托时；申请中只记名字），什么都不变的 rename 也就对了；代价是
  被委托目录里每个 RENAME 多两次读。
- **已知窗口**：上面"授予后只有本挂载写"的论证靠内核在改名字期间持有目录锁、集合在应答之前更新。应答超时
  （`--reply-timeout-secs`）后内核放开锁，超时的请求仍在跑：它的读回或更新可能晚于本挂载之后的改动，留下旧值；
  按 inode 路由的 LINK 也不经目录分片，名字在授予前落地、更新在集合装上之后才到，期间别的客户端又改过这个
  名字（且已空闲归还）时会写回旧值。都要求本挂载对同一目录有两个改动同时在途，未处理。每次改名字后再看槽位，不是 DIR_DELEG 了（写被拒、
  `dir_lease::forget` 删了它、重新申请成 DIR_MUTATE）就丢掉集合并退避。跨目录 RENAME 先归还两边的委托
  （集合在别的分片上），并退避；RMDIR 一个被委托的子目录先放弃它。
- **归还**：空闲 5 s（每次授予一个定时器，带代号，旧授予的定时器自己退出；空闲归还后退避清零）；租约事件
  （召回 WILL_REVOKE_IN、撤销、心跳答未持有、长轮询丢失或失败）经包了一层的 invalidator 交给
  `Delegations::lease_event`，向目录的分片发 `Undelegate`：丢集合、释放 DIR_DELEG（申请者在 PS 上挂着，
  Drop 生效即被唤醒），之后 30 s 不再申请，再被召回加倍，最多 5 分钟。
- **强制撤销窗口**：召回事件到达即排 `Undelegate`，之后的请求都排在它后面；只有长轮询把召回送晚了 5 s
  宽限以上（被撤销后），集合才会在事件到达前继续答，最多答到事件或下一次心跳。
- **够不到目录所在分区**（用户定：按设计排队等）：心跳答"持有"时记下**发出**的时间（`FsState::lease_seen`，各分片共享；
  委托只在答复的版本等于授予的版本时记，心跳也不改委托槽位的 epoch；授予和写成一批也记）。`local()` 入口对持有的
  目录的请求（名字、READDIR、FSYNCDIR、本地文件和本地目录里的请求，`Delegations::governing_held`）看上次显示持有是否
  已超过一个心跳周期加 5 s 宽限：超过就不从内存答（可能已被撤销、召回没听到），改为**单独问这个目录的分区**
  （`lease_tasks::heartbeat_one`，2 s 上限，按发出时间记）——会话的心跳要等齐所有分区、内部还重试，一个慢或黑洞的分区
  会把挂载上所有委托都拖住、超时后把好好的委托连同没写出的改动放弃掉（评审发现，`a_slow_heartbeat_elsewhere...`）。
  答持有（同版本）就照常继续；答未持有或版本不同就放弃、报丢失；不通就每 100 ms 再问，每轮先看槽位（丢轮询、心跳
  答未持有已删了它就结束，走存储路径），到"上次显示持有 + 一个心跳周期 + 5 s + `--reply-timeout-secs`"（从变旧算起，
  不从这个请求算：排在后面的请求内核早已答了 EIO，同一分片上几个不通的目录不会一个接一个各等一遍）放弃委托、按 3c-1
  报丢失。门在 `served_on` 转发之后，所以只占目录自己的分片，期间这个分片上别的目录的请求也排着。时间只往后记（
  晚到的旧发出时间不覆盖新的）；授予按申请发出的时间记。已知：5 s 宽限写死，分区的 `--lease-revoke-grace-ms`
  调小时窗口比这里大；单独问的 2 s 上限小于 SDK 首次尝试的 5 s，分区主机静默死掉时路由要靠会话心跳或长轮询刷新；
  单独问答未持有、而会话心跳也已答未持有时，退避多加倍一次、多 release 一次（幂等）。测试用 `lease_tasks::HEARTBEAT_TEST_FAIL`（某个 ino 的心跳失败，会话心跳和单独问都算）和
  `HEARTBEAT_TEST_SLOW_MS`（会话心跳变慢）。
- **本地改动（`local.rs`）**：持有时（先看槽位）CREATE、UNLINK、同目录 RENAME（不涉及目录）在本地答：集合先变，
  记下每个名字批前的值；新文件的属性和数据全在 `Delegations::local`，它的 GETATTR /
  SETATTR / OPEN / READ / WRITE / FLUSH / RELEASE / LOOKUP 都本地答，没有文件租约、不进 `FsState::inodes`，fd 按
  角色（写 / 读）计数。UNLINK 或覆盖式 RENAME 碰到还开着的本地文件，先写批（它成为已存储、打开着的文件，之后照
  "打开时被删"处理，最后一次 close 回收）；没开着的本地文件被删就不写出。没有"没名字的本地文件"这种状态：
  它曾在空闲归还时随目录一起丢掉，临时文件（create + unlink 后只经 fd 读写）的数据因此丢失（评审发现）。
  批在第一个改动后 `--deleg-batch-delay-ms`（2 ms）、或攒满 64 个文件 / 64 MiB 时写出（`DelegCommit`；目录的
  待写文件数与字节数记在 `Held` 里），也在任何需要存储里的目录的事之前写出：SYMLINK / RMDIR、移动或覆盖目录的
  RENAME、新文件或目录的 fsync（`FsyncDir`）、超过 64 MiB 的写或 truncate（之后走存储路径）、归还（召回、空闲、
  丢失）、Destroy。净效果为空的批（建了又删）不写。
- **MKDIR**（持有时）本地答：新目录像新文件一样进 `local`（`meta::new_dir_meta`，号归 `name_shard(父, 名)`），集合里是
  DT_DIR。它的批写目录 inode（意图记录里 `is_dir`，没有数据单位）、名字之后把父目录的链接数加上新子目录数（结算器
  同样按名字算、在名字之后；父目录的属性缓存随之作废），并**在写批之前**申请新目录的 DIR_DELEG：授予就以空集合委托
  给本挂载（`Delegations::born`，槽位进 `held_leases`，空闲定时器）。空集合是对的：授予时名字还没公开，别人不可能
  改过它（与批并行申请时，授予可能晚于名字公开，期间别的客户端建了又放开就会漏看，评审发现）。被拒就只是不委托；
  授予到写完之间到达的召回（`lease_event` 记进 `recalled_new`）让它写完就归还、不委托；这期间长轮询丢失或溢出时召回
  不会补发（`drop_after_lost_poll` 只看 `held_leases`），新目录照常委托，申请者等到空闲归还（推断，未复现）。只在带新
  目录的批多一个往返。**新目录的第一个改动先写父目录的批**（用户定的简化）：写出之前它在存储里不存在，里面的
  LOOKUP 本地答 ENOENT、READDIR 本地答 `.` 和 `..`、FSYNCDIR 写父目录的批；其余（CREATE、MKDIR、SYMLINK、UNLINK、
  RMDIR、RENAME、LINK 进它）在目录分片上先写父目录的批、再按此时的路由重新投递（`local::in_new_dir`），所以子目录
  从不在名字落盘前攒改动，也就没有跨分片的写批顺序。代价：每个新目录第一次改动多等一个父目录批（本机 ~3 ms）。
  申请中（未持有）的 MKDIR 不写批，转给 `name_shard(父, 名)` 同步建，号归名字的分片。号若归目录的分片，一个被委托
  目录里建的子目录全在它的分片上，子目录再被委托时名字请求全挤在一个分片：8 个写者各写一个子目录，6 个落在同一
  分片（实测，`w/w*` 的 ino 全是 9 mod 16）。
- **由谁服务**（`Delegations::served_on`，路由和 `local()` 入口、出口共用）：本地目录里的请求、本地的文件或目录在它所在
  目录的分片上（前者先判：把新文件 LINK 进新目录时先写新目录父目录的批，回来再写文件的）；持有的目录的名字请求在
  该目录的分片上；申请中的目录由 `route` 路由，不在此列（否则转给名字分片的 MKDIR 会被送回目录分片，来回转）。
  入口按它把排错地方的请求转过去（排队时目录还在本地、轮到时已写出并在自己的分片上被委托），出口再看一次（处理中
  写出了批）。入口转发、LINK 的先后、提前申请与召回记账都没有能区分的测试（效果是计数记在错的分片、或罕见的竞争）。
- **批只在目录的分片上写**：在别的分片上执行、又需要它的请求在路由时先扣下（`Delegations::held_back`），由一个
  不在分片上的任务把 `DelegCommit`（或 `Undelegate`）排到目录的分片、`Barrier` 等它跑完，再投递原请求——分片从不
  等分片。扣下的是：LINK 到有待写改动的目录；跨目录 RENAME（归还两边，再写所有待写的批）；RMDIR 和不在本地答的
  RENAME（写所有待写的批：被删或被覆盖的目录可能有没写出的名字，路由时不知道是哪个）。同目录里覆盖一个有待写
  改动的子目录的 RENAME 同样转出去再回来。正在写的批也算待写（`Delegations::flights`）：
  批一取走 `before` 就空了，否则紧跟在最后一批 UNLINK 后面的 RMDIR 不被扣下（评审发现）；扣下的 `DelegCommit`
  （`wait`）等在途的批落地、再写剩下的。期间内核持有这些目录的锁，所以不会有新的改动插进来。别的分片上的归还（RMDIR 删掉或
  跨目录 RENAME 移走一个被委托目录时 dispatch 里的 `undelegate`）不写批，扣下时已写完。没有这一步时
  LINK / 跨目录 RENAME 在自己的分片上写批，与目录分片并发：丢写、拆掉在途的批（评审发现）；`rm -r` 的 RMDIR
  看到的存储里还有已本地删掉的名字，ENOTEMPTY（实测）。代价：有待写批时，任何 RMDIR 和不在委托目录里的 RENAME
  都先把它们写出。
- **写批**（`autumn_fs::batch::commit`，全程带委托的租约）：意图记录 → 新文件的全部数据单位、再 inode（≥64 KiB 的
  单位与同批的 inode 是不相干的请求，放在一起时 inode 可以先落地，结算器会把缺数据的文件命名出来；评审发现）→
  名字（先写后删）、名字少了的已有 inode 降计数（委托租约下的比较写，各 inode 并发；归零的并发写墓碑，再逐个
  回收或记进 `unlinked_open`）、目录 mtime → 删记录
  （删不掉只记日志：存储已完整，留下的记录结算出来什么都不变）。数据从本地文件里移出，不复制。批号 = 授予版本
  << 20 | 本次授予的批序号。还开着的文件与批并行申请租约（有写 fd 要 WRITE，只有读 fd 要 READ；名字公开前
  没人能抢新 inode），写完后按角色建槽位和 `InodeState`，fd 数记进 `FsState::open_here`，之后走普通路径。申请失败
  时槽位记为已撤销（同租约丢失：WRITE 被拒）。
  写批前读要降计数的 inode 也并发。
- **批在后台写**（`local::start_batch` / `finish_batch` / `write_all`）：批由目录所在分片的 committer（每个分片一份
  自己的 `FsState`，`Shards::spawn` 建，与分片共享各张按 inode 键的表；同一分片的几个目录的批在它的锁上排队）在分片的
  请求循环之外写，分片照常本地答别的改动。以前批在分片上内联写：`cp -a` 600 个文件 199 个批、每批 ~4.9 ms，共 970 ms
  全挡在下一个请求前面（strace：utimensat / write 各 ~0.9 ms，都在等批）。每个目录同时只有一个批在写（结算器按批号
  顺序补记录），落地后经 `FsRequest::BatchDone` 回到目录分片交接文件（`Adopt`、`born`；失败时放回名字、归还、报丢失），
  期间攒下的改动接着写下一批。定时器与攒满触发的批不等（攒满时已有在写的才等它，内存有界）；需要存储状态的
  （`DelegCommit { wait }`、FSYNCDIR、归还、Destroy、存储路径的改动、要先写批的本地改动）用 `write_all` 等在途的批、
  再写剩下的——落地后还要再看一次有没有在途的批：`finish_batch` 自己会把期间攒下的改动开成新的一批，这时待写为空而批在
  飞，只看待写就会提前返回（自查发现，`fsyncdir_waits_for_the_batch_started_when_the_one_in_flight_lands` 修前红）。
  **这条路会丢数据**：召回时 `undelegate` 也走 `write_all`，提前返回就会在批还在飞时归还委托，归还把名字的 version 推进
  （`Pending::Drop` 置 `e.version`，`admits` 比较它），那批的写入全被围栏拒绝、名字按丢失报出。4 挂载轮流写同一目录的实测
  里偶发丢文件（2/4 轮，cp 全退 0 ⇒ 静默），日志正是"changes were lost"与"lease epoch N is not admitted"同毫秒。守卫
  `a_give_back_during_a_batch_loses_nothing`（直接发 `Undelegate`，召回事件的送达时机不定；消融红）。那个多挂载复现本身
  窗口太窄、不能当判据（消融它也绿），所以归因靠代码链加这个确定性测试。在写的批里的文件留在 `local`（`flying` 是发出去的字节，READ 从它答，`data` 已空）：WRITE、OPEN、改 size
  的 SETATTR 先等批落地，之后作为已存储的文件走普通路径；只改属性的 SETATTR 本地答，同时记进 `Patch`，批后作为
  SETATTR 排给文件的归属分片（每个字段最后一次的值）；没开着的这类文件被删时留在 `local`，批后成为已存储文件，由
  下一批删名字、回收。不等的批不带还开着写 fd 的新文件（之后还要写，带上就得等），连同只指向它的新名字留给下一批，
  最后一个写 fd 关闭时排下一批；`write_all` 全带。**周期 sync 也全带**（`local::sync_open_files`，`--dirty-sync-secs`）：
  本分片上有这种文件（且不在在途的批里）的委托目录，没有批在途就开一批全带的，有批在途就记 `Held::take_open`，`finish_batch` 落地后接着开的
  那批读到它就全带（`start_batch` 里 `takes_open`）——sync 不等批：committer 是一个分片各目录共用的锁，等一个目录的批
  可能排在别的目录的批后面，整个分片的请求跟着等（评审发现，第一版就是等的）。写出后文件像攒满 64 个时一样随批申请
  WRITE 租约、交接，之后的写走普通缓冲和周期 sync；申请失败（被拒或出错）时槽位记为已撤销，之后的写 EIO（同上文）。
  写者在批写的时候来的下一次 WRITE 等这批（和它落地时接着开的批）落地（`batch_first` → `write_all`，同攒满时），一个文件
  最多一次：之后它是已存储的文件。实测（同一集群、一个挂载，600×260 KB `cp -a`，新旧交替，记守护进程 CPU）：sync 30 s
  时新代码不运行，13 对 831–1518 vs 1013–1477 files/s；sync 1 s 4 对 1036–1366 vs 1029–1466；守护进程 CPU 两边都是
  190–270 ms，测不出差别（同一二进制自身约 ±20%）。以前它只在
  守护进程里，直到 close、fsync、64 个文件 / 64 MiB 或归还——而"空闲"只看名字操作，目录有人用就不归还，崩溃丢的
  不设上限；现在与委托目录外的文件一样，丢的约为一个 sync 间隔加一批。代价（推断）：只靠查名字维持委托、唯一没写出的
  就是开着的文件的目录，sync 时分区不通超过客户端重试预算，这批失败、按丢失报（批失败的通常语义），以前这时什么都
  不写、等它关闭。测试 `a_new_file_kept_open_is_written_by_the_periodic_sync`（sync 1 s，同目录每 250 ms 建一个文件，
  开着的文件 4 s 内存下、之后的写也存下；去掉调用即红，比它晚建的文件已存下）、
  `a_sync_meeting_a_batch_in_flight_has_the_next_batch_take_the_open_file`（sync 5 s，唯一一次落在暂停的批上、后面排着
  改动；sync 不记标记、`start_batch` 不读标记各自即红）。批失败时放回的是这批的批前值（覆盖期间的改动记下的值：失败的批是
  最后写的，它的批前才是存储里的；没有测试区分）。在写的批里文件的 READ 没有测试（测试造不出 `fuser::ReplyData`）。
  实测（`--3disk`、TCP、fs 13 个分区，4 个挂载，files/s，关委托 / 内联写批的两轮 / 后台写批）：单进程 `cp -a` 600×260 KB
  342 / 535、420 / **1344**（PS 写每文件 6.04 → 3.15）；`rm -r` 1439 / 3425、3179 / 3485；目录树复制 1092 / 2318、2333 /
  3882；1 挂载 8 写者 656 / 797、720 / 2509；4 挂载各 8 写者、目录预先建好 1175 / 1264、1324 / 4504；目录现建时 1268 /
  480、734 / 852（仍慢于关：委托在挂载间交接，见"何时委托"）；两个挂载轮流写一个目录 181 / 136、160 / 174。字节全部核对。
  单进程 `cp -a` 的设计目标（3000–6000）还没达到。
  **剩下的串行链**（剖析，`cp -a` 600×260 KB，1315–1420 files/s）：批不在 cp 的路径上（不打 debug 日志时每批 12–17 个文件、大小稳定、从不
  攒满；一次一批，所以写批几乎一直在忙，耗时之和接近墙钟，这不说明它是瓶颈）。每文件约 0.73 ms = cp 自己的 CPU ~0.25 ms
  （几乎全是内核：读源、把 260 KB 拷进 FUSE；拷到 /dev/shm 的基线每文件 0.2 ms）+ 守护进程处理 ~0.14 ms + 约 7 个 FUSE
  请求（LOOKUP、CREATE、WRITE、两次 SETATTR、FLUSH、RELEASE）各两次线程切换。守护进程 compio 线程忙 ~35–40%，不是 CPU 打满，
  是 cp 与守护进程轮流。单个请求的处理：本地 WRITE ~90 µs（新缓冲清零再拷，页逐个缺页），其余 3–20 µs。本地写因此直接
  接过 fuser 在会话线程上从请求拷出的 `Vec`（空文件从 0 写）或追加不清零（`extend_from_slice`），compio 线程（同一 600 个
  文件）160–180 → 120–130 ms，`cp -a` 1315–1421 → 1445/1522 files/s。按这条链，单个 `cp` 进程 3000 files/s 意味着每文件 ≤0.33 ms，
  而本机 /dev/shm 都要 0.2 ms。**"减少每文件的请求数"已被证伪**：同一挂载上把挂载侧系统调用从 11.1/文件（`cp -a`，1321
  files/s）降到 4.9/文件（python 的 open/write/close 循环）反而更慢（1219），`cp -r --no-preserve=all` 10.1/文件 1415 落在
  噪声里。`cp` 每个文件只写一次 260 KB，已经是大写入，请求条数不是它的瓶颈。真正按请求数吃亏的是**按小块写的程序**：
  `tar -x` 默认 10 KiB 一块，一个 260 KB 文件 27 次 WRITE，共 ~31 次系统调用/文件（另含 fchown / fchmod / utimensat 各一次，
  解压确实要 setattr）。实测（同集群、委托开）：`tar -x` 默认 609–818 files/s，`tar -b 2048`（1 MiB 写）1339–1671，去掉三个
  属性调用只在小写入时值 +28%、大写入时落进噪声。合并小写只能靠内核的写回缓存，而它不可用（见"内核协商"）。
  测试 `local_writes_of_every_shape_keep_their_bytes`（接过缓冲、追加、中间覆盖、越过末尾留洞、在有内容的文件开头写；消融
  "追加也直接接过"、"从 0 写总是接过" 都红）。
- **丢委托**（`Delegations::drop_dir`：槽位不再是 DIR_DELEG、批失败、`unsure`、归还）一并丢掉这个目录的本地文件；
  批失败时当场释放委托（之后走存储路径的那个请求重新申请租约，先结算留下的记录；不释放的话它会在委托下立刻写，
  应用看到半个批），再退避。
- **丢了没写出的改动，应用看到什么**（`Delegations::lost`，`drop_dir` 里统一报；批失败时先把它取走的名字放回
  `before`，`restore_batch`），同 Linux 的写回错误：这个目录里新建、没写出的文件，打开着的 fd 上的读、写、fsync、
  stat 答 EIO，close 成功，直到内核 FORGET（`lost_files`，在 `local()` 入口按 ino 判，文件已不在本地表里，按归属分片
  路由，所以每个分片都判）；目录的下一次 FSYNCDIR 答一次 EIO（`fsync_failed`；按目录不按 fd，Linux 的 errseq 是每个
  fd 一次；由目录或新文件的 fsync 自己触发的批失败当次就报，不再记，之前没报的照样留给目录的 fsync；内核 FORGET
  目录时清掉）。**发现丢失的那一次 fsync 就是报它的那一次**：`local()` 入口的 `answer_lost` 跑在丢失存在之前，而紧跟
  其后的 `until_shown_held` 正是放弃委托、丢掉待写改动的地方，所以等完它要再查一次（`local.rs`，`governing_held`
  那一支）。只在入口查时，触发丢失的 FSYNCDIR 自己落到 `dispatch.rs` 的非委托分支答 `Ok(())`——在改动刚被扔掉的那
  一刻说它们已持久，EIO 留给下一次（消融即红：`the_fsync_that_finds_the_delegation_lost_reports_it`）。
  **文件也一样，而且不限于 fsync**：`on_file` 里几支先写批、再把请求交回去（超过 64 MiB 的写与改 size 的
  SETATTR、在飞时的 OPEN / WRITE、LINK），而写批失败正是丢失发生的地方，所以 `local_here` 回来后在交回边界
  再查一次（`local.rs`，盖住这几支和两处出口转发；入口那次转发在 `local_here` 之前，由目的分片的入口自己查）。文件归别的分片时这只省一次转发——归属分片的入口 `answer_lost` 本来
  就答 EIO；名字哈希到目录自己的分片时它后面没有分片，少了这一查就落到存储路径，答的是被拒的批从没写过那个
  inode 的 ENOENT，而契约要的是打开着的 fd 上答 EIO（消融即红：
  `the_setattr_that_loses_the_file_reports_it_on_the_directorys_own_shard`）。代价是每个交回的请求多一次
  `answer_lost`（一次枚举匹配，文件请求再加一次集合查找），与入口本来就在付的那一次同量。内核里这些名字的条目
  （`notify_inval_entry`，经失效线程）、目录的属性和这些文件的页与属性（`inval_inode`）
  作废，本地新建的名字消失、本地删掉或覆盖的名字回来；建了又删、净效果为空的名字不算丢失；error 日志（目录、名字数、
  文件数），`LOST_TOTAL` 计数（守护进程没有指标端点）。报得保守：被撤销后下一个客户端的结算可能已经把这批补完（组里
  已有名字写出、或整组能向前），持有者这边仍按丢失报——它不知道结算的结果，Linux 的写回错误同样是"可能丢了"；这样
  补完的文件在本挂载上一直答 EIO，按名字新打开、stat 也是，直到内核 FORGET 它（还有 fd 开着就不来）。`syncfs` 报不了
  （普通 /dev/fuse 不转发）。fsync 碰上 `fsync_failed` 时只报错，不先推出目录当下待写的批（Linux 是先写再报）。
- **召回时说"正在刷"**：召回事件到达（`lease_event`）时目录还持有，就每 2 s 发一次带 `flushing` 的心跳（最多 10 次，
  直到不再持有），分区据此把撤销推迟到最多召回后 20 s：一批写超过 5 s 宽限期（分区重开、split 冻结）也不会被撤销、
  被拒。心跳任务不在目录的分片上：分片被别的请求占住（等租约到 RPC 超时）、`Undelegate` 排不上时照样发，申请者最多
  等 20 s；只有整个 compio 线程卡死或进程已死才不发，5 s 后照常撤销。
- **批在写时丢委托**（同一分片上 `check` 发现槽位丢了、`until_shown_held` 放弃，或别的分片上的 `undelegate`）：`drop_dir`
  把在写批的名字按它的批前值算进丢失（`Flight.names`，同 `restore_batch`），连同本地文件一起报；批随后写成的话，这些
  文件在本挂载上答 EIO（报得保守，同上），为它们申请来的租约归还。没有测试（评审发现，造不出批在写时丢槽位）。
- **已知代价**：写者在批写的时候关了、读者还开着，交接时仍按取批时的角色持 WRITE 租约，读者关闭前别的客户端写得 EBUSY
  （评审发现，未处理）。
- **已知代价**：本地 MKDIR 后父目录的 nlink 在本挂载上到批写出前是旧的（内核按 attr TTL 缓存那次 GETATTR）。
- **已知代价**：委托目录里的 UNLINK 立即答，回收（`Sweep`）排到各文件的归属分片；紧接着的 RMDIR 要等这些分片跑完
  排着的回收（`held_back` 的 `Barrier`）。实测：先 `rm -r` 600 个文件、紧接着 `rm -r` 一棵 20 目录的树，树的删除从
  不委托的 ~1250 掉到 ~630 files/s；树单独删 ~2950。回收后置是委托之前就有的设计（"UNLINK 先回复、后回收数据"），
  委托让它堆得更快。
- **已知窗口**：申请中转出去的 MKDIR 与 `Delegate` 并发（以前在目录分片上串行），`mutate` 拿到 DIR_MUTATE 后无条件
  写槽位，可能盖掉刚装上的 DIR_DELEG，之后 `check` 丢集合并退避（推断，未复现；只损失委托）。路由时 `held(D)`
  的同目录 RENAME 到分片上才发现槽位丢了，走存储路径时没有先写别的目录的待写批。
- **新文件归名字所在的分片**（`meta::alloc_inode_for(name_shard(D, 名))`，和不委托时一样），本地期间在目录的分片上
  服务：路由时（`Delegations::deliver`）按 ino 的请求（`local::file_ino`，FORGET 也算）若文件在 `local` 里就去目录的
  分片。写批后文件从 `local` 移出，同一步把内核对它的 lookup 计数和打开状态排给归属分片（`FsRequest::Adopt`），
  之后的请求直接到那里；还排在目录分片上的（批写的时候来的）跑到时文件已不在 `local`，转给归属分片（`local()`
  的出口）。以前号在目录的分片上分配、归它：之后按 ino 的一切（读、打开、`rm -r` 时每个文件的回收 Sweep）都
  排在这一个分片上，实测 `rm -r` 600 个文件关 1213–1430 files/s、开 872–962；按名字分配后（同机、负载 ~13）
  `rm -r` ~1400 → 3086–3298，`cp -a` ~295 → 440–565，8 写者各写一个子目录 ~580 → 706–806。`Adopt` 搬 lookup 计数和
  打开着的文件的 `InodeState`（meta、extent 表、cached_version、open 计数），归属分片缺了它也会从存储懒加载，
  没有能区分的测试；丢委托（`drop_dir`：批失败、槽位丢失、`unsure`）时目录分片上这些文件的 lookup 计数留着不清
  （只是表项）；没写出就被删的本地文件在删时清掉。SIGTERM 关停时 Destroy 同时到各分片，目录分片
  批后转给归属分片的请求和 `Adopt` 可能落在归属分片的 Destroy 之后被丢（答 EIO，租约靠 TTL 过期）。
- **代价**：被委托目录的所有名字请求在一个分片上串行，同一目录多个写者时比按名字分片慢（推断，未测）；没有预取 inode，LOOKUP 命中时属性仍读一次 inode；每次委托两轮
  `Barrier` 加一次全量扫描。
- 本地改动的测试（同一文件）：20 个文件建、写、改权限、关闭，写出前存储里没有、本地答得出，一个批全部写出；
  rename、覆盖式 rename、unlink 随批写出，失去最后名字的 inode 被回收；召回先写批，别的客户端看得到挂载的名字；
  批写出时还开着的文件之后的写照常落地；批中断（`BATCH_TEST_STOP`，200 KB 的文件）：写完 inode 后，下一个客户端
  结算把名字补上，写完数据单位或只写了记录，名字被丢弃、没有 inode；LINK 到有本地新名字的目录得 EEXIST；本地
  删空的目录 RMDIR 成功（RMDIR 与目录不在一个分片上）、有未写出新文件的 ENOTEMPTY；本地新文件 truncate 到
  100 MiB 写进存储；FSYNCDIR 写批；写 fd 与读 fd 跨批，都关后别的客户端拿得到 WRITE；委托丢失后本地文件不再答；
  打开着被删的新文件撑过召回、最后 close 回收；批被拒时新文件的 fd 答 EIO、目录 fsync 报一次 EIO、内核条目与目录属性
  作废、计数涨、本地删掉的名字回来；召回后批卡 8 s（过了宽限期）仍写完、别的客户端等到持有者归还才拿到；批卡在名字删除前（`BATCH_TEST_HOLD`）时 RMDIR 等它；批失败后
  的 SYMLINK 先结算记录；被委托目录里建的子目录按名字分到各分片。消融全红：CREATE 不本地、归还前不写批、批不
  降计数、开着的文件不接上、LINK 不扣下、RMDIR 不扣下、inode 先于数据单位、大 truncate 留在内存、丢委托留下本地
  文件、fd 不分角色、在途的批不算待写、打开着的本地文件被删不先写批、批失败不当场释放、MKDIR 不转、FSYNCDIR
  不写批、心跳不通时照常从内存答、等过应答超时不放弃、不单独问目录的分区（会话心跳慢时被拖住）、丢失的文件不答 EIO、丢失后 fsync 不报、探测放弃委托后不重查丢失（那次 fsync 答成功）、交回边界不重查丢失（那次 SETATTR 答 ENOENT）、不作废内核条目、批失败时不放回名字、召回时不发 flushing 心跳、存储路径的改动前不写批（本地新建 x 后 symlink x 得 EEXIST）、新文件号在目录分片上分配、本地文件不按目录分片
  路由（批写的时候来的写落进被移走的数据里，丢了）、排在目录分片上的请求不转给归属分片（写进了错的分片的缓冲）。
  后台写批的测试：批卡在途时目录分片照常本地答 CREATE 和 chmod，chmod 批后落到存储的文件上，期间的改动 2 s 内由下一批
  写出（空闲归还要 5 s，所以不是它写的）；开着写的新文件不进后台批、最后一个写 fd 关闭后写出；在途文件的 WRITE 等批落地
  （文件覆盖了一个已存储的名字，所以开着写也进后台批）。消融红：批在分片上内联写、不套用 `Patch`、落地后不接着写下一批、
  不留开着写的文件、在途文件的 WRITE 不等、RMDIR 的扣下不算在写的批、覆盖子目录的 RENAME 只看 `pending`。
  本地 MKDIR 的测试：本地答（存储里还没有、lookup / getattr / readdir / 里面的 lookup 都本地答），批写出目录 inode、
  父目录链接数 +1、新目录被委托；`mkdir -p ta/tb` 再在 tb 里建文件，各层都写出、ta 的链接数 3；带新目录的批在写完
  inode 后中断，结算补名字和父目录计数，只写了记录就中断，名字、inode、计数都没有；申请中的目录里的 MKDIR 在名字
  分片上建（另一个分片卡住 barrier 时照样答）。消融红：MKDIR 不本地、新目录里的改动不先写父目录、批不算父目录
  计数、新目录不委托、子目录号不按名字分片、`served_on` 把申请中的目录也算上（MKDIR 在目录分片和名字分片间
  来回转，评审前自查发现）。覆盖一个有待写或在写批的子目录的 RENAME 先扣下、
  等它写完（`Moved::After`，看 `unwritten`）：批内联写时靠 `RenameOwned` 排在子目录分片的批后面，后台写之后那个分片
  空着，存储路径的空目录检查读到批已改过的名字（评审发现；测试只卡子目录的批，`BATCH_TEST_HOLD_DIR`，等待期间不许
  先答；消融回 `pending` 即红）。未覆盖：跨目录 RENAME 带待写批的扣下、申请租约出错的已撤销槽位。
- 测试：`crates/manager/tests/fuse_dir_deleg.rs`（本地应答且集合随改动走，含在别的分片完成的 UNLINK；
  别的客户端的创建 3 s 内召回成功、之后看得到它的名字；有意图记录先结算再委托；分区丢了委托后第一次
  写丢集合；跨目录移出归还；两个分片同时委托不互等）。消融全红：不接召回、不本地答、不更新集合、不检查槽位、
  不处理 SettleFirst、跨目录不归还、转发的 UNLINK 不更新、`Barrier` 在分片上等、RENAME 后不读回。
  `a_dangling_name_is_unlinked_by_its_batch`：悬空名字的 UNLINK 现在本地答，随批删掉。"任何错误都当没写"
  （同步路径的 `Changed::Unsure`）没有测试了：委托目录里同步写的只剩 MKDIR / SYMLINK / RMDIR / LINK / 涉及目录的
  RENAME，没造出写后失败的情形。另有
  `a_change_before_the_grant_is_read_not_replayed`（`DELEGATE_TEST_HOLD` 停在申请之前，别的客户端删掉本挂载
  申请中建的名字，不复活）。未覆盖：日志里的名字读回（窗口造不出来）、READDIR 超过一页的分页、`forget_if`、
  强制撤销。

## 挂载侧的操作路径

### 读 I/O 线程池（`read_pool.rs`，`--read-io-threads`，默认 4）

compio 没有 work-stealing 调度器 —— 一个 runtime 就是一个线程，它发出的句柄全是
`!Send`。所以这里的"多线程"和仓库里别处一个意思（PS 的 P-log / P-sst 就是这样）：**一组
各自独立的单线程 runtime，各自持有自己的连接，靠 channel 喂只含 Send 数据的活。**

读路径能这么切，是因为 `prepare` / `execute` 早就分好了：`prepare` 那一半才需要
`&mut FsState`（inode 缓存、写缓冲 flush、extent map），`execute` 一点都不需要 ——
它只拿着一份 `(key, 子区间, dest 偏移)` 的计划和一个 client。派发线程仍是**唯一**读写
`FsState` 的人，所以 lease 一致性、extent map 的语义一个字都没变。

跨线程送的是 `ReadJob`，**不需要 unsafe impl Send**：`ChunkSpec` 全是自有数据，
`fuser::ReplyData` 因为 `ReplySender` 带 `Send + Sync` 超 trait 而天然 Send。client
**不跨线程** —— 每个 worker 自己连（同样 scope 到整个 `fs/`，所以计划里的相对 key
解析结果一致），job 里没有任何 `Rc`。

- **round-robin 派发，不按 inode 哈希**。读之间没有任何顺序要求（每个读回自己的内核
  请求，`prepare` 已经把依赖状态的部分都解完了），而哈希会把"多个线程读同一个大文件"
  这种模型加载形状全压回一个线程。两种路由实测吞吐**没有可分辨的差别**（差值落在同一
  配置重复跑的波动里），所以取简单、且不牺牲那个形状的那个。
- **worker 里必须 spawn，不能 inline await**：inline 会把并发上限压到线程数，比单
  runtime 还差。池子买的是"同样并发、更多 CPU"，不是更少并发。
- **job 不能丢**。派发失败（没配池子、或所有 worker 的 channel 都关了 = 线程死了）时
  `submit` 把 job **原样还回来**，调用方在自己的 runtime 上跑。丢掉不是静默的
  ——`fuser::ReplyRaw::Drop` 会替没发出的回复答 EIO —— 但把"集群本来能服务的读"变成 EIO
  仍然是用户可见的失败，而且靠那个 Drop 等于把正确性押在 fuser 版本细节上。
  `submit_round_robin` 有单测钉这四种情况（空池 / 轮转 / 跳过死 worker / 全死回退）。
- **就绪等待有上限**（`READY_TIMEOUT` 20s）。建池时 fuse session **已经挂载**，请求正在
  桥里排队，所以一个连不上的 worker 会卡住整个挂载点的系统调用；而裸 TCP connect 到黑洞
  manager 只受 SYN 重试约束（分钟级）。放弃一个 worker 只损吞吐，不损正确性。
- **代价**：每线程一个 client ⇒ 每个 mount N 套连接池 + N 条 manager 连接。缓冲池是整个进程
  一份（`--ucx-regpool-cap-bytes`，默认 16 GiB，按需长块），线程多了不再按线程数放大；每个
  线程认领一块（默认 64 MiB），所以 5 个线程至少各有一块。TCP 上是普通堆内存（只占写到的页），
  UCX 上是 **pin 住的页**，计入 RLIMIT_MEMLOCK。
- ⚠️ **UCX 下未测**。上面全部数字是 loopback TCP。`--transport ucx` 时池子会按线程数多开
  UCX worker，而本仓库记录过 UCX worker 创建走**宿主级 devx 自旋锁**、以及 fuse 在 UCX 上
  的 daemon 崩溃（TCP 不崩）。默认二进制不带 `ucx` feature（`--transport ucx` 直接 panic），
  所以这条路要专门构建才够得着。真跑 UCX mount 时先用 `--read-io-threads 0` 对照。

**为什么要做**：8 并发读时 mount 在 ~2600 MiB/s 到顶，8 流反而掉到 ~2070，而 8 个
`autumnfs` CLI 进程读同一批文件、走同一条 loopback TCP 能到 5466。守护进程的 compio
线程被钉在一个核上（per-thread CPU 时间：compio 394 jiffies vs 内核通道读线程 3）。
每个字节要在那一个线程上过约三次（网络收进 pooled buffer → memcpy 进结果 → 回复写
`/dev/fuse`）。实测（8 个独立 1 GiB 文件，每轮核对字节数，两轮同向）：

| `--read-io-threads` | p=1 | p=4 | p=8 |
|---|---|---|---|
| 0（旧行为） | 885 / 878 | 2006 / 2066 | 2211 / 2213 |
| 2 | 882 / 805 | 2965 / 2445 | 3705 / 3081 |
| 4（默认） | 710 / 739 | 2937 / 2776 | 4763 / 4488 |

p=8 在 t=4 上到 5186~5396（第二轮实验）= CLI 那 5466 的 95%~99% —— mount 不再是瓶颈。
p=1 在 700~940 之间来回，跨配置看不出趋势（是噪声，不是回归）—— 单流是**每请求延迟
绑定**的，内核对一个同步读者不并发下发 FUSE 请求，池子改不了这一点。

机制本身也验过（p=8，per-thread CPU jiffies）：派发线程从**打满变空闲**，总量几乎守恒
—— 是同一份活摊开到多个核，不是加了开销侥幸变快：

| `--read-io-threads` | MiB/s | `-com`（派发） | worker 各线程 | 合计 |
|---|---|---|---|---|
| 0 | 1874 | **435** | — | 435 |
| 2 | 3318 | 7 | 220 / 207 | 427 |
| 4 | 4542 | 7 | 118 / 96 / 102 / 96 | 412 |

### 内核协商（`ops.rs::init`）—— `abi-7-28` 是性能地板，也是新风险面

`fuser` 必须开 `abi-7-28`：`FUSE_MAX_PAGES` 与 INIT 应答的 `max_pages` 字段都在这个 feature
后面，缺了它内核把**每个**请求夹在 32 页 = 128 KiB，`set_max_write` 形同虚设。实测把它打开，
读 **898 → 1621 MiB/s（+81%）**，写不变（写不受请求数限制）。1 MiB 是内核 256 页夹逼后的
真实上限，设更大无效。

**抬 ABI 地板会让新 opcode 变得可达，要看的是"落到我们已实现的方法上"的那些，不是拿 ENOSYS
的那些。** `FUSE_RENAME2` 就是：7-23 起 fuser 会解析它并派发给同一个 `Filesystem::rename`
并带上 flags，而我们的实现忽略 flags、底下是 POSIX 覆盖语义 —— 实测 `RENAME_EXCHANGE`
**返回成功**却做了单向 rename，目标那份内容直接没了。现在 `flags != 0` 一律 EINVAL；
守卫在 `scripts/fuse_chaos.sh` 的 T3。（`RENAME_NOREPLACE` 到不了我们这儿，VFS 先返回
EEXIST，但同样被拒。）

**`FUSE_WRITEBACK_CACHE` 不协商（实测过，别再试）**：开它内核会把小写攒进页缓存、按 `max_write` 回写，`tar -x` 默认形状
因此快 50–75%（609–818 → 1067–1195 files/s）。但三条都不划算：① `cp -a` 慢约 15%（中位 1313 → 1109，四对交替，关的那组还更
稳），它本来一次写 260 KB，写回只多一次页缓存拷贝；② **免费的 `tar -b 2048` 比开写回还快**（1339–1671）；③ **它打破跨挂载
一致性**：`scripts/fuse_page_cache.sh` 的 TAIL 与 CLOSED 变红——别的挂载追写后，本挂载开着的 fd 看不到新 EOF，连重新打开
`stat` 都还是 0（关掉即全绿，同一二进制对照）。根因在内核侧、服务端改不了：写回模式下 `fuse_change_attributes` 对普通文件
从不采用服务端报的 size，只有本地写和 truncate 能改 i_size，所以我们无法把真实大小交给内核。解压加速的办法写在
docs/ops.md（大块写）。

**`FUSE_CACHE_SYMLINKS`**：`symlink` / `readlink` 实现在 `ops.rs`，核心在 `autumn_fs::dir`
（见 fs CLAUDE.md「Symbolic links」）。链接的目标建好后不变，所以 INIT 协商了这个能力，内核把
READLINK 的答案留在页缓存里，不必每次走过链接都问一次（HuggingFace 快照里每个文件的 open
都要走过一个链接）。内核不给就只打 WARN，照常工作。测试 `crates/manager/tests/fuse_symlink.rs`
（真实挂载：HF 缓存形状、`cp -a`、悬空链接、指向目录的链接，以及 `autumn-s3` 读同一棵树）。

**`FUSE_FLOCK_LOCKS`（协商了）与 `FUSE_POSIX_LOCKS`（故意不协商）—— 这个 trap 没有任何发现手段。**
两个标志各管一半、互不相干：协商哪一半，哪一半的**全部**仲裁就归守护进程，连同一个挂载上两个进程之间的
也归我们（内核从此不再判）；不协商的那一半内核继续在本挂载内自己判。我们只要 `flock`
（跨挂载互斥的是 kernel JIT 缓存那把锁），所以 `fcntl` 字节范围锁留给内核：挂载内正确、跨挂载不互斥、
**不报错**（`ENOLCK` 会打断一切顺手加锁的程序），这条写进了 docs/ops.md。

危险在于：**fuser 0.15.1 把 `lk_flags` 丢了**。`FUSE_LK_FLOCK` 常量在 `fuse_abi.rs` 里有，
但 `request.rs` 派发 `SetLk` 时只传 `(ino, fh, lock_owner, start, end, typ, pid, sleep)`，
所以 `setlk` 收到的请求**分不出** flock 和 fcntl。`file_lock` 把每个请求都当整文件处理，
正确性全靠"没有协商 `FUSE_POSIX_LOCKS`"这一条；谁哪天顺手加上它，每个字节范围都会被静默地
折叠成整文件，fuser 这边没有任何东西能发现。（`getlk` 同理不实现：`F_GETLK` 只在
`FUSE_POSIX_LOCKS` 下才会发过来。）

### 文件锁（`autumn_fs::file_lock`）：本地一层 + 租约一层

一把 `flock` 要经过两层，缺一层都是静默错误（消融各自红）：

- **本地表**（每个 inode 一张，键是内核的 `lock_owner` = open file description，
  `dup` 共享、第二次 `open` 不共享，正是 flock 自己的身份）。它存在是因为协商之后内核不再判
  同挂载内的冲突，而同一个 client 在 PS 那边**永远不和自己冲突**（重复请求是续租或改模式）。
- **锁租约**：名字是 inode 键加一个 `0x03` 字节（`key::lock_key`），和写围栏的名字
  （`ino_lease::name` = inode 键本身）**不是同一个**，所以加锁既不会拿走也不会丢掉写 fd 的
  writer slot。共享锁 = `MODE_STABLE`，排他锁 = `MODE_WRITE`：PS 的 `CLASHES` 矩阵里这两个模式的
  关系恰好就是两种锁该有的关系（STABLE 之间 Compatible，和 WRITE 互相 Deny，WRITE 对 WRITE
  非 force 即 Deny，而我们从不 force），所以**没有为锁新增模式，PS 一行没改**。

只有本地表的"最强模式"发生变化时才动租约，所以第二个共享持有者不花一次 RPC，一次编译只付一次
grant 加一次 release。排他锁会写 `OP_LEASE` 记录（writer slot），共享锁只在内存。

要点：
- `SetLk` 一律按 ino 路由，所以**所有**表改动和租约调用都在该 inode 属主分片的串行循环里做。
  阻塞请求不另开 task 停在那儿等 —— 那样一个并发的 unlock 会在它拿到 grant 的同时把租约还掉；
  它带着自己的 deadline 被重新塞回本分片队列（`dispatch::set_lk`，50 ms 起、退避到 500 ms，
  每次 ask 都是一次租约往返）。`local::file_ino` **故意**不认 `SetLk`（注释写在那里）：
  被委托目录里新建的文件，它的 Release 在目录的分片上答，而 `SetLk` 仍按 ino 走 ——
  代价是那种文件的 close 可能先于解锁被答复（`LOCK_NB` 调用方多重试一次），
  换来的是"一个 inode 的锁只被一个分片碰"。
- `SetLk` 不走 `drain_all_pending`：锁不读不写任何 inode 状态（extent map、size 都不碰），
  而阻塞请求每次重试都会回到这里 —— 要是也 drain，一个等锁的人就能让本分片的写者
  每秒停 20 次（流水线写实测值 249 → 338 MiB/s，停的就是它）。
- 阻塞请求最多等 `--reply-timeout-secs` 然后回 `EAGAIN`。**不是 `EINTR`，这条是实测出来的**：
  内核把 setlk 的 `EINTR` 答复转成 `ERESTARTSYS`（"locking is restartable"），没有待处理信号时
  它直接漏到用户态变成 errno 512（实测 30.008 s 后返回 512）。deadline 本身必须有：
  fuser 对 `FUSE_INTERRUPT` 回 ENOSYS 且从不告诉文件系统哪个请求被中断了，而内核对已经交到
  用户态的请求是**不可中断**地等答复的 —— 无限等 = 被 kill 的进程永远 D 状态。
- 关 fd 时内核**不发**解锁请求，只在 RELEASE 上带 `FUSE_RELEASE_FLOCK_UNLOCK`（fuser 不暴露这个
  位，但它带的 owner 就是当初加锁那个）。所以 `ops.rs::release` 在 Release 之前先投一个
  `SetLk{kind: None}`：同一个 inode 走同一个分片队列，顺序有保证，而且不会被 write-behind
  的延迟 Release 一起推后。消融（不投这个请求）：红，10 s 内锁没还回来。
- 心跳（`lease_tasks::heartbeat_locks`）连锁名字一起续租：一次编译远长于 30 s 的 TTL。
  它和 inode 租约的心跳是 `join!` 并发跑的，不是排在后面 —— 一个黑洞分区会把
  `heartbeat()` 卡住整个 RPC 预算，而锁租约 30 s 就过期（委托那边已经吃过这个亏）。
  锁名字不是 inode 键，poll 的事件会被 `sort_events` 忽略，所以心跳答 "not held" 是唯一能发现
  锁丢了的地方；发现了就**重新申请**（`file_lock::regain`）—— 还持着锁的人不会再发请求，
  没别的路径会去补。被拒才打 ERROR，应用无从得知（POSIX 没这个通道）。
  **重新申请也在 inode 的属主分片上做**：心跳任务只把 `FsRequest::RegainLk` 投给它
  （`FsState::regain_on_owner`，`Shards::spawn` 装上；没有分片的前端没装，心跳就地申请）。
  原来在心跳任务上直接 `regain`：它先把 `lease` 置空再 await 申请，这时插进来的 unlock 看到
  没有租约可还、删掉表项，随后落地的 grant 没处记——分区上留一个没人续租也没人释放的锁租约，
  别的挂载被拒到 TTL（评审发现）。一次 reopen 会让那个分区上每把共享锁都走这条路。
  代价：申请现在占着属主分片（分区不通时到 RPC 预算）；分片卡住超过一个心跳周期时，同一个
  inode 会被投多个 `RegainLk`，每个多问一次（推断，未复现，没加去重）。
  共享锁在分区 reopen 时一定会丢（共享持有在 PS 侧只在内存，而 reopen 的 grace 只给
  "作为键存在"的名字，锁名字从不作为键写入），所以这条路径不是兜底，是必经的。
- 降级（`LOCK_EX` → `LOCK_SH`）不是原子的，`flock(2)` 自己就这么写：release 是整个名字一起还，
  所以先还再要共享，中间别的挂载能插进来。**要共享那一步被拒时必须告诉调用方**
  （丢掉本地持有、答 `EAGAIN`，正是 flock(2) 说的 "either blocks, or fails if LOCK_NB"）；
  评审抓到的就是这里：原来只打 WARN 还答成功，于是两个挂载都以为自己持有，且永久 ——
  还持着锁的人不会再发请求，`leased()` 也不再看这个 inode。
- 干净卸载（`Destroy`）会把锁租约还回去（`give_back_all`），别的挂载不用等满一个 TTL。
  Destroy 发给每个分片，**每个分片只还自己拥有的 inode 的锁**（`FsState::owns`）：表是共享的，
  整张清掉会把别的分片正在处理的 inode 的表项一起删掉，那边的 `regain` 落地后同样没处记。
  代价：已经停掉（panic）的分片的锁没人还，等 TTL。

测试：`crates/manager/tests/fuse_flock.rs`（两个真实挂载：跨挂载排他与共享、同挂载第二个 fd、
锁名字不是写围栏、关 fd 还锁、阻塞请求在对方释放后返回、没人放手时 30 s 后答 EAGAIN、
挂载被 kill 后按租约 TTL 放锁）和 `crates/manager/tests/fs_file_locks.rs`（不需要 libfuse：
降级被拒要告诉调用方、丢了的租约会重新申请、卸载把锁还回去、一个分片只还自己的锁）。消融七项各自红：
INIT 不带标志、本地表不判、不要租约、`release` 不投解锁 `SetLk`、降级被拒仍答成功、
`regain` 不重新申请、卸载不释放。`crates/manager/tests/fuse_flock_regain.rs`（直接驱动分片：
`REGAIN_TEST_HOLD` 把重新申请停在申请之前，这时发的 unlock 必须等它，之后别的挂载拿得到排他锁）。

### 写租约推迟到第一个字节（`write::ensure_write_lease`）

**写意图的 open 被别的 client 挡住时不再拒绝，而是用读租约开成，把写租约留给第一次真写。**
跨挂载 `flock` 本身不足以让 kernel JIT 缓存跑通：`filelock`（torch inductor 与
huggingface_hub 用的那个）开锁文件是 `O_RDWR|O_CREAT|O_TRUNC`，然后 `flock`，然后关掉，
**一个字节都不写**；而写者租约围栏落在 `open(2)` 上（`lease_mode_for_open` 把任何非
`O_RDONLY` 映射成 WRITE 并当场申请），所以第二个挂载在 `flock` 发出之前就吃 EBUSY。
`filelock` 在 open 处只接 `FileNotFoundError` 与 `PermissionError`，EBUSY 是致命
`OSError`——编译直接挂掉。

**为什么不是"open 处阻塞等"**（一度选过这条，被实测推翻）：我们能阻塞的上界是
`--reply-timeout-secs`（30 s），而 torch 自己给的预算是 `LOCK_TIMEOUT = 600`；更要紧的是
等待者在这期间处于**不可中断**的 D 状态（内核在等一个已交给用户态的请求的回复，与当初逼出
flock 截止时间的是同一件事），把截止时间调大只是把杀不掉的窗口拉长。实测每次持锁 = 一次
`g++`，2.2–3.4 s，但排队的人要等的是**前面所有人持锁时间之和**：四个进程抢一个 cache 目录
时每进程自己就持锁 11.6–17.7 s，真实模型配 CUTLASS 走 `nvcc` 只会更久。

什么都没让出去——两个挂载**仍然**不会同时写同一个文件，变的只是"开了但不写"的 fd 不再被拒：

- **Open**：`Conflict` / `RevokePending` ⇒ `defer_write_lease`。本挂载已持读租约（读 fd 已开、
  第一个写者到来的升级路径）就只在原槽上 `add_ref(WRITE)`，**零 RPC**；什么都不持就
  `acquire(READ)`（`CLASHES` 里 `t[r][x]` 是唯一一个 READ 被拒的格子，所以别人持 WRITE 时
  读者照给）。这样槽的状态是 `writer_refs > 0 且 mode == READ`——`mode` 文档里"本挂载当前
  真正持有的最强租约"的另一半。
- **第一个字节**：`check_write_allowed` 认出这个状态答 `NO_WRITE_LEASE`，Write arm 据此
  （**只在**这个 verdict 上）调 `ensure_write_lease` 升级，EBUSY 从 `open` 搬到了这里。
  这个 verdict 必须单独命名，不能落到 `Ok(())`：`mode` 不是 WRITE 时 `write_lease_for`
  会退到 `inodes[ino].write_epoch` 或 `ANON`，而 ANON 是告诉分区**跳过围栏**——一次没人
  在检查排他性的写。
- **升级成功就在租约下重读 inode**（不是只丢掉）：本挂载持读租约期间对方写者是靠**关闭**
  才把 size 发布出去的，拿着之前的缓存去 flush 会把那些字节截掉（消融实测：200 字节的文件
  被发布成 10 字节，丢 190）。只 `remove` 不够，评审查出来两处：`truncate_held` 在提交点
  无条件 `get_mut(..).unwrap()`，缓存被挖空就**panic 掉分片任务**（消融 a9 复现）；
  而 `ensure_inode_cached` 重建时 `open_count: 0`，本挂载还开着别的 fd 时下一个 RELEASE
  就会走"最后一个"分支（逐出条目、丢掉这个 inode 的预取块）。所以 open_count 跨这次替换
  保留。**`truncate_held` 的 `old_size`/`has_inline` 也必须在升级之后再读**：拿升级前那份
  会让后面每一步都按一个存储里没有的大小走——偏小时 GROW 路径的 `clean_beyond_eof` 会把对方
  在那之后写的 extent 当残渣扫掉（消融 a10：A 写到 200、B 缓存还是 100，截到 150 时
  [100,150) 读回来全是 0，50 字节的数据丢失）。
- **仍然留着的洞（本次没修，改动之前就有）**：提前返回那一步用的是**缓存里的** size，所以
  一个持读租约的挂载把文件截到"正好等于自己缓存里那个大小"时会**静默什么都不做**。拿锁文件
  的快路径要的就是这个提前返回，两者只能二选一；按"不可复现不修"的规矩这里保持现状。
- **⚠️ 本挂载还有没发布出去的脏字节时不推迟，照旧 EBUSY**（`defer_write_lease` 第一件事就
  查 `is.dirty`）。那些字节只可能是在一个已经易主的租约下写的，永远落不了地；而推迟的话
  Open 自己的缓存重载（`needs_reload` 一律 `inodes.remove`，不看脏不脏，而新读租约的 version
  总是更新）会把它们**悄悄丢掉**，之后 `fsync` 对着已经被扔掉的字节报**成功**。EBUSY 把它们
  留在原地、留给 fsync 响亮地失败，那才是应用知道自己字节没落地的方式
  （`fuse_lease_loss.rs::a_writer_whose_lease_was_forgotten_does_not_flush_over_the_next_writer`，
  消融红）。这个判断必须放在**状态被造出来的地方**：放到第一个字节那里就太晚了，缓存已经没了。
  对这件事要服务的负载没有任何损失——锁文件以 `O_RDWR` 打开、从不写，永远不脏。
- **truncate 也要**（`truncate_held`，在 `new_size == old_size` 提前返回**之后**调用）。
  改大小就是写。顺序是死的：提前返回在前，正是它让零长度锁文件的 `open(O_RDWR|O_TRUNC)`
  一个租约都不需要；放到前面去，`filelock` 每次开锁文件都会多付一次升级并被拒。
- **Release 不降级**（`compute_release_action` 多要求 `slot.mode == MODE_WRITE`）：从没拿到
  writer 槽的挂载没有东西可还，降级只会把读者正用着的读租约 release 掉再要一遍，两次白跑的
  RPC。
- `setattr` 的错误不再是写死的 EIO，而是和别的 op 一样走 `err_to_errno`（否则改大小被围栏
  挡住与存储故障长得一模一样；`segment::hold_transient_write` 的 EBUSY 一直也是这么被压平的）。

测试：`fuse_flock.rs::the_filelock_protocol_works_across_mounts`（`filelock` 逐个系统调用的
协议，含 unlink→unlock→close 的释放顺序）、`a_deferred_write_lease_is_refused_at_the_first_byte_and_loses_nothing`
（第一个字节 EBUSY；对方写完关闭后重试成功，且 200 字节一个不少）、
`a_deferred_truncate_is_refused_too`（自己的文件和 fd：失败的 write 会让内核在下一次
`ftruncate` 上报它自己攒的错，与守护进程答什么无关）、`fuse_lease_1.rs` 的两个两挂载用例，
`a_deferred_truncate_takes_the_lease_once_the_slot_frees`（**授予**的那一支：对方放手后
截断要成功、要拿到 writer 槽，且 B 缓存落后时对方的字节一个不丢）、
`a_deferred_write_fd_upgrades_in_place_on_its_first_byte`（fd 不关不重开，槽就地
READ→WRITE）、`fuse_lease_drain.rs`（poll 失败后对方的 open 被服务、第一个字节才冲突）、
`fuse_lease_loss.rs`（脏字节不推迟），外加 `dispatch.rs` 三个单元测试。消融十项各自红在
自己的断言上：open 不回退、verdict 不认、Write arm 不升级、升级不丢缓存、truncate 不升级、
降级不看 writer 槽、`setattr` 压平成 EIO、脏字节也推迟、升级只丢缓存不重读（panic）、
`old_size` 在升级前读（丢 50 字节）。

真实工作负载实测：两个挂载共享一个 `TORCHINDUCTOR_CACHE_DIR`（在挂载上），两个 CPU
inductor 冷编译都跑完——14.5 s 与 39.9 s，19 个文件 273 KB。拿锁的交接曾要付一次 dentry
TTL，见下一节（已修）。

### 内核拿着的 inode 没了就答 ESTALE，不是 ENOENT（`dispatch::stale_handle`）

**Open 来的是 ino，不是名字**：名字是内核自己从 dentry 解析的，而那个 dentry 它可以按
`--attr-ttl-secs`（30 s）一路不问。别的挂载删掉这个名字时，本挂载什么都收不到——普通
（未委托）目录这边没有租约，文件自己的租约又在 close 时还掉了，所以**没有谁能发、也没有谁
能收**这条 entry 失效（`inval::entry_invalidator` 只有委托目录在用）。答 ENOENT，内核就
信了它被告知的那句话——这条路径不存在——继续留着 dentry，于是一个只是需要被创建的名字，
`open(O_CREAT)` 在剩下的 TTL 里一直被拒。

ESTALE 才是内核会动作的那个答案：`do_filp_open` 对它重试一次并带上 `LOOKUP_REVAL`，
`fuse_dentry_revalidate` 因此发一次真的 LOOKUP 而不是信超时，那次答 ENOENT、dentry 转
negative，`O_CREAT` 随即把文件建出来。一次往返换掉一个 TTL。

- **哪一处在答**：Open 臂的存在性检查（`get_inode`，消融 a3 证明走的是它，不是租约申请）。
  申请那两处（Open 臂与 `defer_write_lease` 的 `AcquireResult::NotFound`）同一个条件、同样
  改了，但**没有测试覆盖**：存在性检查总是先一步，只有"检查之后、申请之前被删"这个窗口才
  轮得到它们。那两处的证据其实更硬：`LEASE_NOT_FOUND` 只在分区授予后读到 inode 键不存在时才答，
  读失败答的是 `LEASE_UNAVAILABLE`（落到别的臂），所以它是**类型化**的，不靠任何字符串。
  已知（本改动之前就有，未修）：`NotFound` 这一臂直接返回，不动 `held_leases`，所以升级路径上
  本挂载那个槽会留着不撤销，`cache_trusted` 还会按它答 `stat`。
- **"记录不在"是问存储问出来的，不是从错误消息里读出来的**（`record_is_absent`，用
  `kv_get_opt`）。消息答不了这个问题：`kv_get` 对缺键说 "not found"，而**一次路由耗尽也带着
  同一个子串**——`AutumnError::NotFound` 显示成 "key not found"，错投的帧会被重试，
  `routing_exhausted` 再把它折进 "… after 10 refreshes: key not found"，split 之后分区地址还
  没注册时就到得了这里（评审发现；第一版按子串判，注释还写着"不认读失败"，与代码相反）。把存储
  抖动报成陈旧句柄会让内核白扔一个好好的 dentry。代价是 open 已经失败时多一次读（每次锁交接
  一次），换掉的是一个 TTL；号不复用，所以"现在在"等于"从来没有不在"，探测自己失败就保留原错误。
- `err_to_errno` 的 ESTALE 臂放在 ENOENT 臂前面是条保险，不是今天的判据——消息里既没有
  "ENOENT"也没有"not found"，所以两臂对调什么都不变（实测）。
- **实测（同一台机、同一个集群、A/B/A，相隔几分钟）**：`filelock` 的 hold 3 s / take 探针，
  改前 take 要 **31.02 s** 才拿到锁、锁文件上 **561** 次 ENOENT；改后 **2.82 s**、**0** 次
  （持有者在自己的 3.01 s 放手，两个进程的时钟差 0.2 s ⇒ 交接 ~10 ms），还原后复测一次同样
  是 2.82 s / 0。
- **编译时间测不出差别，别拿它当证据**：两个挂载共享一个冷 cache 的 inductor 编译，带本改动
  跑了五轮 14.7–15.7 s/进程（本地盘对照 14.8/15.5，单进程冷编译挂载 14.6、本地 14.3）。
  **上一段那句"A 的 39.9 s 比单进程多出来的就是 ENOENT"是错的、已被实测推翻**：ENOENT 清零
  之后第一轮仍出过一次 14.7/39.0，随后五轮都没再现，原因未定位；而"单进程 22.2 s"这个基线
  本身也复现不出来（现在 14.6）。编译里 B 几乎不碰这条路：它一直在轮询，所以总在 inode 还
  活着的时候开到它。
- **无名 inode 那一半是另一条，已修**：见下一节 `nameless_inode`。本节这条只管"记录没了"。
- **ESTALE 也可能漏到应用**（推断，未复现）：内核只重试一次。重试的 LOOKUP 命中别的 rank 刚
  建的名字、而那个 inode 又在同一个窗口里被删掉时，第二次 OPEN 的 ESTALE 就没有预算了。
  `filelock` 在 open 处只接 `FileNotFoundError` 与 `PermissionError`，所以那次编译会挂——重试
  次数在内核手里，守护进程挡不住。
- 测试：`fuse_flock.rs::a_lock_file_the_other_mount_deleted_is_created_again_at_once`（两个真
  挂载，走 `filelock` 的释放顺序，断言重新创建成功且 ino 变了——ino 不变就说明内核是从旧条目
  答的）＋ `ops.rs::errno_tests`（产生端对映射端）。消融三项各自红：产生端改回 ENOENT
  （open 得 ENOENT，正是现场症状）、去掉映射臂（得 EIO）、`record_is_absent` 恒 false（得
  ENOENT，这一项同时证明走的是存在性检查而不是租约申请）。

### 还活着但没有名字的 inode 也答 ESTALE（`dispatch::nameless_inode`）

上一节管的是"记录没了"，这一节管它够不着的那一半：**最后一个名字被删掉、而持有者还没 close
的那段时间里，inode 是故意活着的**（`unlinked_open`，为的是别人开着的 fd 还能读）。记录在、
租约也授得出，所以**改之前**按名字来的 Open 会**成功**地开到一个没有任何名字指向的文件，在它上面
加的锁谁也排不掉：下一个调用者查名字发现不在，就自己建一个文件、锁自己的——**两边都以为自己
持有那把锁**。持有者 close 当时也结束不了这个状态：回收要 EXCLUSIVE，而开进来的那个挂载持着
租约，回收被拒，于是 inode 比造出它的那个窗口活得还久。（**改之后这两句都不成立了**：被拒的
Open 在申请租约之前就返回，所以它不持租约，RELEASE 的回收也就拿得到 EXCLUSIVE。）

这样的 Open 来自陈旧 dentry：**本挂载自己的 unlink 当场把自己的条目置 negative**（和本地文件
系统一样），所以在本挂载上按名字开几乎到不了无名 inode（"几乎"：同挂载的 Open 与还没答完的
UNLINK 抢，dcache 命中可以排在 0 落盘之后——那次得 ESTALE、重查得 ENOENT，是一个合法的线性化，
结果无害）；能到的是别的挂载缓存了 `--attr-ttl-secs` 的那条条目，而那条没有人能去失效（普通目录
这边没租约）。所以答 ESTALE，让内核回去做一次真的 LOOKUP——答 ENOENT，`O_CREAT` 随即建出文件。

**管的是 Open，不是 lock**：`SetLk` 这条路上没有任何 nlink 判断。unlink **之前**就开着 fd 的那个
挂载，照样能在无名 inode 上 flock 成功并被授予——这条改动只拦"名字没了之后才按名字开进来"的那
些，所以说"锁恢复互斥"只对这类调用者成立。

- **判据**：Open 臂存在性检查拿到的那个 meta，`nlink == 0` 且 `open_here` 里没有本挂载的 fd。
  nlink 是 `get_inode` 已经读回来的（授予时 `with_value` 也带着），**不多一次往返**；
  `change_links` 在调 `remove_unreachable_inode` 之前就把 0 写进了存储，所以读得到。
- **fd 这个例外是实测出来必须有的，不是保守**：持有者自己还能经由
  `/proc/self/fd/N` 重开它删掉的文件，那条路**用 inode 而不是目录项**，去掉例外后它得到
  `Stale file handle (os error 116)`——内核在那里没有名字可以重新解析，所以**不会**救回来
  （消融实测）。用 `open_here`（fd 计数）而不是 `open_here_or_held`（fd 或租约）：丢掉轮询的
  那个挂载槽会在没有 fd 的情况下被丢掉，fd 才是"本进程还开着"的那个事实（见
  `crates/fs/CLAUDE.md`，两者为什么分开记）。
- **顺带修掉的一个陈旧读**（未单独写测试）：rename-over 也让被覆盖的 inode 掉到 nlink 0。另一个
  挂载缓存着旧名字时，以前它会静静地打开**被替换掉的那个文件**；现在那次 Open 答 ESTALE，重新
  LOOKUP 就拿到新 inode。"写临时文件再 mv 过去"是最常见的原子保存形状，所以这条值得记一笔。
- **剩下的窗口（未修，已知，评审发现——我原来的文档一条都没写）**：
  - **0 落盘之前**。`dir::unlink_read` 先按读到的值删名字、再 `change_links(-1)`（顺序是故意的：
    中途被别人换掉的名字不能算到这个 inode 头上），所以**两次写之间**名字已经没了而 nlink 还是 1，
    这期间从陈旧条目来的 Open 照旧通过。委托目录（`--dir-delegation` **默认开**）这个窗口更宽：
    `local.rs` 的 unlink 先在内存里答掉，存储里的计数要等批次的 `move_links`，也就是
    `--deleg-batch-delay-ms`（2 ms）再加批次自己（`crates/fs/CLAUDE.md` 量的中位 2.8 ms，有长尾）。所以本改动是把窗口从"一次 RELEASE，而且进来之后租约还会把回收挡住"缩成"一次
    compare_put 的往返"，不是消灭它。要真消灭得让名字与计数同一个事务——仓库在这件事上一直是
    "namespace 不是多键事务"，本改动不碰它。
  - 而且进了这个窗口的开启者**连 `filelock` 自己的那道保险都躲过去**（读代码推的，未实测）：
    它拿到的 `granted_meta` 是那一刻存储里的 inode，nlink 还是 1，GETATTR 又在持租约时直接答
    缓存（`meta::cache_trusted`），所以它 `fstat` 读回来的就是 1，`st_nlink == 0` 判不中。
    主路径（0 已落盘）相反：Open 被拒，根本到不了 flock。
  - **本挂载同时持着 fd 并且按名字重开**，仍然落到无名 inode 上——fd 例外盖住了这种情形。
    `filelock` 两次轮询之间把 fd 关掉，所以锁这条路上碰不到。
  - **`O_PATH`**（推断，未测）：`O_PATH` 打开不发 OPEN，所以 `open_here` 里没有它；最后一个名字
    没了之后，拿它去 `/proc/self/fd/N` 重开会撞上这一判且内核救不回来。只有"另一个持有者把 inode
    续着"时才是新行为：没人持有时记录已经没了，以前也是 ESTALE/ENOENT。
  - **GETATTR 没有一起改**：`stat` 一个已删的名字仍然从陈旧条目答"存在"（inductor 的
    `os.path.exists` 轮询正是这个形状）。那是另一条（F-FUSE-JIT-CONTENDED-OUTLIER 的 Notes），
    改它要动每个 GETATTR，没有复现之前不动。
- **`filelock` 3.24.3 自己也防这一手**（本机实测版本，按它自己 wheel 的 sha256 核对过，不是本地
  打的补丁）：`_unix.py` 的 open 把 ENOENT 当"瞬时竞争"直接 return（注释写的就是 "On FUSE/NFS,
  os.open(O_CREAT) is not atomic"），而且 flock **成功之后**还要 `os.fstat(fd).st_nlink == 0`、
  是 0 就把 fd 扔掉重来。所以"两个 rank 都以为自己持锁"这个危害，对 ≥3.24.3 的 `filelock` 本来
  就够不着（上一条提交记里把它写成现场危害，是**过度主张，已在此更正**）；够得着的是自己调
  flock 的调用者、老版本的 `filelock`，以及上面那条 rename-over 的静默读——那条没有任何库在防。
  这不改变修法的对错：文件系统不该让按名字的 open 落到没有名字的 inode 上。
- 测试：`fuse_flock.rs::a_nameless_inode_is_not_lockable_through_another_mount_s_cached_entry`
  （三方，无 sleep；修之前确定性复现过——`ino 2 (mount B, no name left) and ino 18 (mount A,
  named kernel.lock) are both held LOCK_EX at the same time`）＋
  `a_holder_still_reopens_the_file_it_unlinked_itself`（fd 例外）＋ `ops.rs::errno_tests`。
  消融两项各自红：去掉 `nlink == 0` 这一判（前者红在 `assert_ne!`，两边同一个 ino 2）、
  去掉 fd 例外（后者红在 ESTALE 116）。**未覆盖**：`open_here` 与 `open_here_or_held` 的区别
  （测试里 A 两者都有，换成后者两条测试仍然全绿）——要造出"持租约但没有 fd"得先让槽被撤销，
  脆弱，所以这条是论证不是测试。

### 页缓存：所有读都走内核页缓存，Open 决定是否跨 open 保留（`open_keeps_page_cache`）

Open 不再回 `FOPEN_DIRECT_IO`。以前回它是为了"测出来的数字不被页缓存命中虚高"——那是测试
便利，不是一致性需要；代价是 `MAP_SHARED` mmap 报 `ENODEV`、6.1 内核每次 mmap 都把整个文件
的缓存清掉、`pread` 读者一次一个请求、第二次加载一样从远端重读。

**Open 拿到的 `fresh_meta` 也是 inode 的现状。** 打开前不持 lease 的 Open 用 `with_value`
申请租约，授予时一并带回 inode（为了 generation 比对，不再另读一次 KV；inode 已删时答 NOT_FOUND，
open 得 ENOENT）；若 inode 仍在 `state.inodes`（dentry 钉着）且不脏，就直接采用它、丢掉 `extents`
缓存。只靠 `inode_cache_needs_reload(cached < acquired)` 不够：本挂载没持 lease 期间别处的写者
关闭不会推过来（`crates/manager/tests/fuse_lease_restart.rs`）。

**是否保留（回 `FOPEN_KEEP_CACHE`）**，`dispatch.rs::open_keeps_page_cache`：
- **打开前本挂载已持有该 inode 的 lease**（且未被撤销）→ 保留。持 lease 期间别的客户端的
  写都会以 WriterClosed/LeaseRevoked 推过来，`inval.rs` 把缓存丢掉。
- **没持 lease** → 用授予时带回的 inode（`with_value`，不走 `state.inodes` 缓存——那份缓存在
  没有 lease 时不可信），`generation` 等于 `FsState.page_cache_generation[ino]`（上次同样这样读到的）
  才保留，然后记下新值。理由：最后一个 fd 关闭时 lease 就还了，租约所在分区只给**当时的**读者推
  WriterClosed，所以之后的改写本挂载一无所知，而 KEEP_CACHE 让旧页一直留着。授予与读在分区上是同一步：
  之后关闭的写者会推失效给我们，之前关闭的写者已经把 generation 落了盘。解码失败 → 不保留（只损失
  缓存，不让 open 失败）。
- **失效通知失败过（sticky）** → 一律不保留，内核在 open 里自己清（在打开者线程上，不在
  派发线程上，不会重演 `inval.rs` 那个自己等自己）。
- 内核 FORGET 掉 inode（lookup 计数归零）时删记录——页跟着 inode 一起没了。

**为什么用 `generation` 不用 mtime / lease version**：`generation` 由每次改字节的路径抬高
（flush 的写、truncate、segment 换图）；mtime 可被 `setattr` 指定成旧值；lease version 只随写者
关闭、撤销抬高，说明不了字节变没变。S3 覆盖写、`autumnfs put`
都换新 ino，是另一个内核 inode，不涉及这里。
**已知窗口（与以前相同，不是本改动引入）**：写者崩在"extent 已落、meta 未 flush"之间时，字节
变了而 generation 没变；未 fsync 的写本来就不保证。

**同挂载写**：写 fd 也走页缓存（直写，无 writeback cache），内核在同一份页缓存里自己保证
一致；可写 `MAP_SHARED` 的脏页由内核回写（close 前的 flush 写出）。写吞吐与 direct-io
持平（4 GiB `dd bs=8M conv=fsync`，交替 4 对：272.8 vs 272.8 MB/s）。写 fd 关闭且 flush
干净时，Release 把刚发布的 `generation` 记进 `page_cache_generation`：这些页就是本挂载在
自己的写 lease 下写进去的，所以 `cp` 进挂载后紧接着加载不必整份重读（以前每次都丢）。

**大小只从 GETATTR 来，所以缓存的 `InodeState.meta` 必须跟着失效走。** direct-io 时每个
`read` 都到守护进程，读路径的 EOF 确认（`get_inode_uncached`）会收下 KV 里更大的 size；
走页缓存后内核在自己的 `i_size` 处就截断，**超出部分根本不发 READ**，而是问 GETATTR——
那里答的是缓存的旧 meta。实测（真挂载 TAIL：A 持 fd 读到 EOF，B 追加并关闭）：A 永远停在
旧 EOF，`fstat` 也是旧值；HEAD 上同一步通过。修法：invalidation 轮询循环把每个事件的 ino
（以及某分区 poll 失败 / overflow 时该分区的全部 held ino）放进 `FsState.meta_invalidated`，
`meta::get_inode`（GetAttr、Lookup 都经过它）遇到标记时从 KV 重读一次（size 或
generation 变了就丢掉 extent map）、清标记。不按版本比较：poll 失败 / overflow 时本来就不知道
漏了哪个版本的事件，只能把该分区持有的 inode 整体标记。**本挂载持写 lease（未撤销）或 inode 脏时不重读**：那时别人改不了文件，
标记（发给我们的 WillRevokeIn）不说明内容变了，而缓存的 size 可能领先 KV（flush 在 put
落地前清 `dirty`，put 失败就停在那里）——收下 KV 的更小 size 就是 `get_inode_uncached`
注释里那条删数据的路（`clean_beyond_eof`）；最初版本只看 `dirty`，评审指出后改。poll 失败
/ overflow 先清空 `held_leases` 再标记，所以那时不再是写者、标记照常生效——没有 lease 的 fd
写会被拒（`check_write_allowed`），重开会重新 acquire。标记在读 KV **之前**取走（读的
await 期间到来的新事件会重新标记，不会被随后的清除抹掉），读失败放回并报错（GETATTR 以前
答缓存，现在报错直到读成功）；FORGET 时也清掉。

**没持 lease 时缓存的 meta 不作数。** 失效事件只推给持有 lease 的挂载，而最后一个 fd
关闭就还 lease；只要内核还引用着 inode（lookup 计数不为 0），`InodeState` 就留在缓存里。
所以 `get_inode` 只在本挂载对该 inode 持有未撤销的 lease（且未被标记）、持写 lease 或 inode
脏时用缓存（`meta::cache_trusted`），否则从 KV 现读并刷新缓存。用旧缓存会：`stat` 停在上次打开时的
大小、再 `cat` 读不到超出部分（内核的 `i_size` 来自 GETATTR，超出部分不发 READ），直到 FORGET；
`chmod` / `touch` 把整份旧 meta 写回（`put_inode` 写调用方的整份 meta），文件缩回旧大小。
truncate（`write::truncate_held`）也用这个判定：`open(O_TRUNC)` 的 SETATTR 先于 OPEN、没有 lease，
从旧缓存大小算起就把 `echo x > f` 当成空操作，留下别的挂载写的尾巴。普通 write 不重读：FUSE 写一定持写
lease；不持 lease 的写只有测试和 Python 裸接口。重读后 size 与 generation 都没变就保留 extent map。
代价（都只在没持 lease 时，与从未打开过的文件相同）：GETATTR / LOOKUP 各多一次 KV get（频率受内核
30 s attr/entry TTL 限制）；OPEN 多一次（存在性检查重读，随后 acquire 后再读一次）；改 size 的 SETATTR
多一次（truncate 的；其余属性套在存储值上，见「每个小文件的串行往返」）；丢失一次轮询后
开着的 fd 没有 lease，每次 READ 多一次，直到重开。B 关闭后 30 s TTL 内 A 的内核仍可能用自己缓存的
旧属性，这是 TTL 本身的语义。

守卫：`crates/manager/tests/fuse_page_cache.rs`（派发层；消融各红一条：不校验 generation /
忽略 sticky / FORGET 不删记录 / `get_inode` 无视标记 / Release 不记 generation / 持写 lease
时仍重读 / 没持 lease 仍用缓存：`getattr_reports_a_write_another_mount_made_after_this_one_closed_the_file`、
`a_truncate_without_a_lease_starts_from_the_current_size`、`a_chmod_without_a_lease_keeps_another_mount_s_write`
/ 内容变了仍留 extent map：
`a_read_without_a_lease_sees_a_write_into_a_hole`）+
`dispatch.rs::page_cache_tests`（判定表，默认 `cargo test` 就跑）+ `scripts/fuse_page_cache.sh`
（真挂载，SHARED/KEEP/REOPEN/HELD/TAIL/PREFETCH/CLOSED/LOCAL/MMAPW；没持 lease 仍用缓存的构建上 CLOSED 变红；不校验 generation 的构建上 REOPEN 与
MMAPW 变红，`get_inode` 无视标记的构建上 TAIL 变红）。

### 预读窗口（守护进程挂载后写一次）与 `max_background`

mmap 缺页按页缓存预读窗口（bdi `read_ahead_kb`）以缺页处为中心读一窗，外加异步预读标记
提前取下一窗；每个缺页线程在飞的量由窗口决定，高延迟下它就是加载器能拿到的大部分吞吐（不是
简单的 窗口 ÷ 延迟：单核 2 MiB、每读 4 ms 实测 735，高于 2 MiB ÷ 4 ms ≈ 512）。**INIT 只能把它调小**（内核给出 128 KiB，取 min），
抬高只能写 sysfs，而只有守护进程知道哪个 bdi 是自己的。

**守护进程写一次（`--readahead-kb`，默认 2048，`0` = 不写；`readahead.rs`）**，形状是从一次事故
里长出来的：以前它在 **INIT 里**打开 sysfs、打不开就让 INIT 失败，非特权容器（如 Kubernetes pod）
因此整个挂载不可用（每个操作 ECONNREFUSED；只读 bind `/sys` 复现过），于是参数和模块都被删掉、
改由运维手写。教训是"**别让挂载依赖 sysfs**"，不是"别写 sysfs"——窗口每次挂载都被内核重置回
128 KiB，Pod 一重建就静默回到慢路径，没有任何报错，所以手写这步会被忘掉。现在：
- **时机 = 第一个非 INIT 请求到达时**（`ops.rs::submit` 里一个 `Once`）。内核**处理 INIT 应答时**
  会设 bdi 的 `ra_pages`，所以在 INIT 里写必被覆盖——消融实测：写进 INIT 后真挂载读回 **128**。
- **失败只一条 WARN，挂载照常**。五种原因分开（各需不同的处置）：`mountinfo` 读不出、本挂载不在
  `mountinfo` 里、没有 bdi 目录（容器要挂 `/sys/devices/virtual/bdi`）、目录在但本挂载的 bdi 号不在
  其下、文件不可写。只读 `/sys` 的真挂载实测：挂载成功、`ls` 与读文件正常，WARN 报
  `error=Read-only file system (os error 30)`。
- **不用 `stat` 取设备号**：那会从会话线程发一个 GETATTR，而只有这条线程能应答它——就是
  `inval.rs` 那个自己等自己的死锁形状。改读 `/proc/self/mountinfo`，`major:minor` 是现成字符串，
  也绕掉了 `st_dev` 解码（fuse 的 minor 会超过 255，实测挂载是 `0:334`，`dev/256` 算错）。路径按
  **字节**比：mountinfo 只转义空格/制表/换行/反斜杠，其余原样，把每个字节放大成 `char` 会把多字节
  路径重编码成匹配不上任何东西（`/mnt/数据` 永远找不到；消融红）。`main.rs` 里在挂载前就
  `canonicalize` 一次——mountinfo 报的是解析过符号链接的绝对路径，而挂载之后再 canonicalize 就会
  踩进上面那个 GETATTR。真挂载 A/B（`--mountpoint autumn-ra`，cwd 在 `/mnt`）：不 canonicalize 时
  挂载照样成功、但 WARN「不在 mountinfo 里」且窗口留 128，canonicalize 后 2048。顺带发现
  **符号链接挂载点原本根本挂不上**（fusermount3 只 `realpath` 父目录、保留 basename，`mount` 报
  `ENOTCONN`），canonicalize 一并修好。
- **只用 `/sys/devices/virtual/bdi/<id>/`**：每个 `/sys/class/bdi/<id>` 都是指进它的符号链接（本机
  核实过，无例外），所以 class 路径在 devices 路径失败时不可能成功，退路是死代码；容器只挂 class
  得到悬空链接，照上面的分类落到"没有 bdi 目录"，而那条话术说的正是"要挂
  `/sys/devices/virtual/bdi`"。探测就是那次写：`exists()` 把"进不去的目录"和"号不存在"报成同一种。
  写完读回一次、把 `requested_kb` 与 `effective_kb` 打进 INFO，读回失败时 `effective_kb=unknown`
  而不是回显请求值（读回本身才是这行的意义）。
- **没有自适应回路**（用户 2026-12-12 定）：最优点尖且非单调（见下表，4 MiB 单核最好、九核崩掉），
  拐点落在单核与多核之间，而控制器唯一能用的信号（吞吐）在真实节点上被 JIT、别人的 I/O、页缓存
  污染。一次性写还可消融，"它在别人的节点上收敛对了"不可测。
- **挂载期间窗口可查**：`set_window` 解析出 bdi 号后把 `read_ahead_kb` 的路径记进进程级
  `WINDOW_FILE`，`current_kb()` **每次现读**（不缓存写进去的值：同一个文件运维、节点侧
  DaemonSet 都在写，ops.md 正是这么教的，而内核也可能没留下请求的值）。两处报它：10 s 的
  `daemon readahead` 计数行多一个 `window_kb` 字段（那些计数基本是窗口的函数，128 KiB 的挂载和
  慢集群在这行里长得一样），外加一个 600 s 的周期报告
  `readahead: kernel window for this mount`，带 `path` / `requested_kb` / `effective_kb`，所以任何一段
  较近的日志里都有当前值，而不是只有挂载那一瞬间打的那行。**没解析出 bdi 也照打**
  （`path=unresolved effective_kb=unknown`：INIT 后还没来过请求，或本挂载不在 mountinfo 里）——这样
  "一行都没有"才只剩旧二进制或进程已死两种解释，而那正是静默留在 128 KiB 的另一半。读不出来是
  `unknown`，不是 0。
  `--readahead-kb 0` 仍然解析并记下 bdi（**报告不是设置**），只是不写、且失败一声不吭。
- **为什么不是 xattr**（挂载上 `getfattr` 是更顺手的查询口）：一实现 `getxattr`，内核就不再缓存
  `no_getxattr`，写路径上的 `security.capability` 查询会变成每次写一个 FUSE 请求——而这条链正是
  花了很多力气缩短的。日志行不花请求。
守卫：`readahead.rs` 单测 4 条（mountinfo 解析含八进制转义、多字节路径、叠加挂载；三种 sysfs 原因
各自可分含悬空链接；可写时真的写进去且读回；**报告跟着文件走**：写进 2048 后外部改成 512，读出 512，
无法解析和文件没了都是 `unknown`）；真挂载 `crates/manager/tests/fuse_readahead_window.rs`（写一次
再换一个挂载冷读 16 MiB——页缓存靠重挂载清掉，只有到得了守护进程的读才动预取计数；背着守护进程把
bdi 改成 1024，下一条计数行必须报 1024；另一条腿 `--readahead-kb 0` 必须报内核的 128 且不打"window
set"那行）；600 s 那行按手工核实（临时改 5 s 跑同一个测试，日志里 `requested_kb=2048
effective_kb=1024`）。消融各自为红：报告回显请求值（报 2048）、计数行去掉字段、不记 bdi 路径
（`unknown`）、`kb == 0` 提前返回（`unknown`）；以及更早的三处（时机挪进 INIT → 读回 128；字节解码
改回 `char` → 多字节那条断言红；去掉 `canonicalize` → 相对挂载点下窗口留 128）。
**客户端模板**：窗口要真到得了集群，还得容器里挂着 bdi 目录。`deploy/k8s/fuse-client.yaml` 是参考
清单（不在 kustomization 里：客户端不是集群的一部分），`deploy/k8s/validate.sh` 查"跑 fuse 角色的容器
必须把 `/sys/devices/virtual/bdi` 读写挂进来，privileged 的容器除外（它自己的 `/sys` 就是读写的）"
——缺了它挂载照常跑，只多一条 WARN，却丢掉约三分之一的读吞吐（mmap 加载器更多）；`/dev/fuse` 和
`SYS_ADMIN` 缺了是响亮失败，所以不查。检测认两种形状：`args: ["fuse"]`，以及起一个 shell 在 app 旁边
拉起 `autumn-fuse`（ops.md 两种都给了）。

`max_background` 64 / 拥塞阈值 48：一窗按 ≤1 MiB 的后台 READ 发出，fuser 默认 16/12 时
超过 12 个在途内核就不再发异步预读。同为 16 MiB 窗口，HEAD（16/12）655–659 vs 本构建
735–763 MiB/s；2 MiB 窗口下没有单独 A/B 过这一项。

**实测**（集群在 netns 里、挂载在宿主、只在 veth 上 netem；单向 1 ms 时 64 KiB
读 4.1 ms，接近跨节点部署的读延迟；1930 MiB 分片冷加载 `load_file` + 逐张量拷贝，MiB/s）。
**加载器用几个核决定了哪个窗口好**，两组都要看：

加载器绑单核（缺页只来自一个线程）：

| 单向延迟 | 128 KiB | 1 MiB | 2 MiB | 4 MiB | 16 MiB | 64 MiB |
|---|---|---|---|---|---|---|
| 0 | 952 | 955–958 | 942–948 | 916 | 835 | 650 |
| 1 ms | 108 | 515–523 | 720–740 | 823 | 749 | 627 |
| 2 ms | 58 | 331–333 | 515–517 | 682 | 705 | 607 |

加载器 9 核（torch 的 `copy_` 多线程，几个线程同时在一个大张量的不同切片上缺页）：

| 单向延迟 | 128 KiB | 1 MiB | 2 MiB | 4 MiB | 16 MiB | 64 MiB |
|---|---|---|---|---|---|---|
| 0 | 2213 | 1979–2010 | 1727–1762 | 1263–1506 | 1089–1107 | 1052 |
| 1 ms | 763 | 1140–1375 | 1095–1334 | **124–188** | 165–241 | 994 |
| 2 ms | — | 981–999 | 1013–1038 | — | — | — |

多核下 4 MiB 塌了：守护进程收到的字节一样（1930 MiB），请求却从约 5 千个（1 MiB 窗口、9 核）
变成 5–6 万个（平均约 36 KiB），每个都付一次往返。**实测的只有请求数和大小**；为什么会碎是
推测、未在内核核实：各线程的切片相距几 MiB，以缺页处为中心的预读窗口互相重叠，已在读的页把
批次切碎，mmap 缺页计数还可能把预读整个关掉；1 MiB 时窗口基本不重叠，64 MiB 时一个窗口罩住
所有线程。"9 核"是 `taskset` 给的核数，没有单独控制 torch 的线程数，所以"多线程 `copy_`
在不同切片上缺页"同样是推测。

最初按单核选了 4 MiB 并上线，多核复测后改成 **2 MiB**，代价明说：单核 1 ms 720–740（4 MiB
是 823，低约 11%），2 ms 515–517（最好的 16 MiB 是 705，低约 27%）；零延迟多核 1727–1762
（1 MiB 1979–2010、128 KiB 2213，低 12–22%）。换来的是多核下不塌（1 ms 1095–1334、2 ms
1013–1038）。**不保证换一个模型（张量大小、线程数不同）不塌**——调内核窗口本身是脆弱的
杠杆，根本办法是守护进程自己预取，内核窗口的影响就小了。
HEAD（direct-io、128 KiB）单核 1 ms 108 MiB/s；8 进程同时加载同一分片（TP rank）：最慢一个
32.45 s → 4.34–4.70 s（4 MiB 时测）；第二次加载：HEAD 17.9 s（全部重读）→ 1.1 s（守护进程读
0 字节）。注意 8 进程**同时**起步时 HEAD 也只从远端读一遍（私有映射共用页缓存），收益来自
窗口，不是字节数。

**守护进程预取开着时复测**（同台、单向 1 ms、预算 1 GiB、mmap 读 1 GiB 文件，每个窗口新起一个
守护进程、页缓存靠重挂载清掉；每趟后等计数行发出再取累计值，平均 READ = 字节 ÷
hits+waits+misses）。上一段那句"守护进程自己预取后内核窗口的影响就小了"**被证伪**：窗口仍值
+39% / +50%，两种形状都是 2 MiB 赢。

| 窗口 | 单核 1 GiB | 九流合计 | 单核平均 READ | 九流平均 READ | 派发 CPU 单核 / 九流 |
|---|---|---|---|---|---|
| 128 KiB | 1277 | 2277 | 128 KiB | 130 KiB | 80 / 70 ms |
| 2048 KiB | 1772 | 3415 | 1006 KiB | 858 KiB | 0 / 30 ms |

九流下平均 READ 是 **858 KiB，不是 4 MiB 那档的约 36 KiB**——2 MiB 在这个形状下不碎批。平均
READ 停在约 1 MiB 是内核单个 FUSE READ 的上限（256 页），所以 **2 MiB 已经把每字节的请求数压到
底**，再往上只增加在飞深度、不再增大请求：这就是不去碰 4 MiB（上表的崩塌点）的理由。派发 CPU
随请求数掉约 8 倍。局限：这九条流相距 113 MiB，**不是相邻线程**，没有复现上表 4 MiB 那个读环
重叠的形状；它证明的是 2 MiB 在独立多流下不碎，不是"4 MiB 已平反"。

### 守护进程预读（`prefetch.rs`，`--prefetch-mem-mb`，默认 1024，默认开）

内核预读每个缺页线程只有约一个窗口在飞，单流读者每个窗口付一次往返；同一挂载 8 线程并行
`pread` 在每读 4 ms 下能到 1.6–2.7 GB/s，挂载本身不是瓶颈。这一层给任何读者那个深度：派发线程
在 Read 臂**先把读请求发出去**，再看它是不是某条顺序前沿的延续、规划前方的块
（`dispatch.rs::prefetch_ahead` → `read::prepare` 规划每块）；块由读线程取进共享的
`PrefetchCache`；读请求在读线程上先查缓存，命中就从内存答，块还在取就等它（`Lookup::Wait`，
整个应答仍在 `--reply-timeout-secs` 里）。

**判定与窗口**（`Detector`）——每条都是实测逼出来的：
- 前沿按**实际读到的字节**判定：≥3 MiB 且读过的字节不少于所跨范围的一半才预取。按"连续几次"
  判定时，4K 随机读偶尔几次落在一起就被当成顺序，p99 从 2.2 ms 变成 24.7 ms（它们去等 4 MiB 块）。
- 容差 2 MiB（一个内核窗口）：内核同一窗口的几个 READ 并发发出、到达有乱序。
- 窗口**随已读字节放大**，至少 1 块（4 MiB）最多 64 MiB。safetensors 加载先碰每个张量的头
  （每处 2–4 MiB、跳 32–86 MiB）再逐个拷贝：一上来就预取满窗口时取了 1.7 倍文件（1.4 GB 没人读）。
- 每文件最多 16 条前沿（9 个线程缺页时 8 条会被反复挤掉）；同一代里一个块只要一次。
  **`issued` 没有过期**（只在 generation 变、`unissue`、文件关闭时清），所以同一次 open 内、
  页缓存被丢掉之后的重读拿不到任何预取——注释里"被服务过的块在页缓存里"的前提那时不成立。
  生产里权重文件一个 open 顺序读一遍，碰不到；写基准时会（见下）。
- **窗口还有第二个天花板：这条前沿的预算份额**（`Detector::share` = 预算 ÷ 活跃 front 数，
  clamp 到 \[块, 窗口\]）。预算是**全挂载**一份而 `max_fronts` 是**每文件**的，默认值正好让一个
  文件的满扇出吃掉全部预算（16 × 64 MiB = 1024 MiB = `--prefetch-mem-mb`）：先到先得时先问的
  前沿占满，后来的一律 `refused`，那些 READ 逐个付一次往返。在途字节由预算定死，所以分配器只
  决定**几条流被流水化**，而单流吞吐对深度是凹的 ⇒ 同样的字节摊开优于堆在前几条。
  只在 admission 生效，**不回收已持有的块**（份额随开文件变小，按新份额驱逐已取回的块等于自造
  `wasted_bytes`）；超额的前沿停止被 admit、自然流干。**"活跃"带时效**（`Front.used` 是 `Instant`，
  阈值复用 `--prefetch-idle-secs`），否则一个开着陈旧前沿的文件会稀释所有活读者的份额。
  份额只在**活跃前沿 > 预算 ÷ 窗口**（默认 16）时才低于窗口；压住时每 10 s 最多打一条
  `daemon readahead: the budget caps how far each front reads ahead`（带 `active_fronts` /
  `share_mib`），这是运维判断"预算配不上扇出"的信号。注意第一条打在**份额刚开始生效的那一刻**
  （前沿还在陆续过门槛，实测一次是 `active_fronts=17 share_mib=60`），稳态值要看后面几条。`cross_check` 相应加了下界
  `预算 ÷ max_fronts ≥ block`（满扇出时每条前沿至少装得下一个预取单位；这是一条有意选的**配置
地板**，不是运行时不变式——两个文件同时满扇出照样超出预算，由缓存照常拒绝。代价：预算 1–63 MiB
原来能启动，现在 exit 2。用户 2026-12-12 定**保留这条拒绝**，条件是报错要把话说清楚，所以它除了四个
数（预算、每条前沿得到的字节、扇出、块大小）还给出能照抄的出路：能过的最小预算、这个预算带得动的
最大扇出（预算连一块都装不下时这条不给，降扇出救不了）、以及 `--prefetch-mem-mb 0` 关掉预读。
`budget_floor_advice` 是单独一个函数，单测遍历块/扇出/预算的组合，断言**它建议的值都能过刚刚拒绝
它们的那个检查** —— 建议本身是错的，别的测试一个也看不出来）。**代价（推断，未测）**：份额的计数走的是所有在预取的前沿，开着几千个
顺序读文件时每次规划 READ 要走十万量级的检查，落在那条单线程的派发线程上；先测再说，真要动就缓存
几毫秒，不是重构。
- **没有"读者都走过就释放"**：那条规则把第二遍（拷贝阶段）要回来读的块全放掉了。

**内存**：块只活在"取回"到"内核读走"之间（之后页缓存里有），守护进程占的约等于每个活跃读者
前方的窗口。预算是上限不是预留：放不下的块不取，读请求照常去集群，**读永不因预算阻塞**。
释放：读满（前沿起点所在的块，前沿自己已从集群读过的那段在接纳时就记为已读，否则永远读不满——
实测这种块两秒内把 1 GiB 预算占满、拒绝了 168 块）、5 s 没人读、文件关闭（`open_count` 归零或
FORGET）、generation 变了。块是普通堆内存：传输层注册池只管接收缓冲，UCX 下总内存 = 预算 + 每
读线程注册池。

**一致性（两层 generation 检查）**：块带规划时的 generation，读请求带 `read::prepare` 刚看到的
generation（`get_inode` 在失效标记后会重读；本挂载写会抬 generation）。`lookup` 发现不一致就丢掉
这个文件的块；`admit` 接纳新一代的块时也清掉旧一代。实测只消融 `lookup` 那层时真挂载 PREFETCH
仍过——改写后第一个读请求一发出，派发线程就为新一代 `admit`，旧块在读线程查缓存前已被清掉；两层
一起消融才变红（A 读到改写前预取的字节）。陈旧窗口与页缓存相同：别处写者关闭的失效到达之前。

**实测**（netns + veth，单向 1 ms ≈ 每读 4 ms；开 vs `--prefetch-mem-mb 0`，交替）：

| 负载 | 关 | 开 |
|---|---|---|
| 单流 `dd` | 0.69 GB/s | 1.7 GB/s（2 ms：0.41 → 1.6） |
| 串行 1 MiB `O_DIRECT` | 211–214 MB/s | 2.1 GB/s |
| vLLM `eager`（`read()` 整个读） | 368–375 | 482–495（2 ms：267 → 488） |
| vLLM 默认加载 Qwen3-VL-4B（bf16，8.27 GiB） | 7.85–7.90 s | 4.77–4.78 s |
| vLLM-Omni 加载路径，bf16 DiT 替身（26.6 GiB） | 1051–1055 MiB/s | 1434–1449 |
| 同上 + `--disable-multithread-weight-load` | 1126–1127 | **1961–1969** |
| vLLM-Omni 路径，Wan fp32→bf16（53.2 GiB） | 323–340 | 372–438 |
| 4K 随机读 p99 | 2.16–2.20 ms | 2.16–2.24 ms |

**真实多 GPU TP4 模型加载**（vLLM-Omni，数据用 `autumnfs put -P8`
写进 24 lane / 24 分区，1 ms，每格一次）："Model loading took"：页缓存改动之前 364 s；关预读 243 s；
开预读 203 s；开预读 + `--disable-multithread-weight-load` **197 s**；本地 NVMe 参照 132 s。
关预读时 `--disable-multithread-weight-load` 反而 286 s——两者要一起用。开预读省的时间大半在
"读权重之前"那段（VAE 用 `safe_open` 逐张量读，137 → 100 s）。早先按单进程替身等比推算的
"改动前约 19 分钟"被这次实测推翻（TP4 下各 rank 并行、只读自己的切片）。

**内存**：6 个 5 GB 文件并行顺序读 3263 MiB/s，RSS 峰值 578 MiB（预算 1024）；预算压到 128 MiB：
拒绝 4914 块、读照常（2932 MiB/s），RSS 峰值 287 MiB——预算只管预取块，走集群的读自己的结果
缓冲不在其内。

**生命周期**：被接纳的块由 `Admitted` 持有，`complete` 交出字节；没完成就被丢弃（worker 死了
带走队列里的任务、没有 worker 接）时析构里释放块、唤醒等待者——否则这块永远"取数中"，每个
碰到它的读都要等满 30 s `--reply-timeout-secs` 再 EIO（评审发现；单测去掉析构里的释放即红）。被预算
拒绝或规划失败的块从 `issued` 撤回（`Detector::unissue`），预算空出后还能再要。

**会变差的**（默认开是有意的取舍，按 JuiceFS / mountpoint-s3 的惯例；低延迟或这类负载用
`--prefetch-mem-mb 0`）：零延迟下 mmap 加载单核 −12%、多核 −37%、`dd` −5%；合成的"9 核 CPU
`copy_`"mmap 加载 1/2 ms 下 −25%/−38%（开着时内核发来的 READ 多一倍多、更碎：13.7k 对 ~5k，
为什么会碎未在内核核实）；Wan fp32 配 vLLM `prefetch` 策略 1893–1927 → 1721–1790。
**mmap 单线程加载的上限在内核缺页路径**：零延迟不预取单核也只有约 945，页缓存全热约 1740——
守护进程预读省掉的只是每次 READ 的网络往返，不是缺页本身。

**预算份额的实测**（netns + veth 单向 1 ms = 2 ms RTT，64 条前沿 = 8 个 1 GiB 文件各 8 段，
**只读一遍不重复的字节**，默认块/窗口，不动 sysfs）。同一 1 GiB 预算，先到先得 vs 公平分：

| 计数器 | 先到先得 @ 1 GiB | 公平分 @ 1 GiB | 两者 @ 8 GiB（参考） |
|---|---|---|---|
| hits | 60763 | 63793 | 64000 |
| 命中率 hits/(hits+misses) | 94.3% | **99.1%** | 99.4% |
| misses | 3637 | **607** | 400–401 |
| refused | 283821 | **40202** | 0 |
| wasted | 164 MiB | **8 MiB** | 0 |
| 8 条流的离散 | 33% | **7%** | 5% |
| VmHWM | 1.26 GiB | 1.30 GiB | 4.28 GiB |

同一对配置跑过两轮，**同向但不同值**（另一轮：先到先得 3316 / 286267 / 108 MiB，公平分
594 / 42331 / 0）——所以可报的是倍数而不是单值：misses 少 5.6–6.0 倍、refused 少 6.8–7.1 倍、
wasted 少 20 倍以上。`wasted` 的轮间波动最大（108 vs 164、0 vs 8），别说成"清零"。

公平分把命中率从 94.3% 推到 99.1%，贴上了 8 倍预算的天花板（misses 607 对 401）。**上表 `wasted` 那一行
不是过冲机制的干净读数**：这个形状里一个文件的 8 段相邻，而 `issued` 是每文件一份、从不过期，所以前一段
的过冲落在后一段读者早已 `issued` 过的块上 —— **根本没发出**（而不是"发出了被邻居读走"），剩下的那点
落在邻居还会读的范围里。数字因此既小又在轮间摆动（108↔164、0↔8）。那 1–2 亿字节的来源是**推断**：
先到先得那腿有 28 万次 refused，被拒的块会 `unissue`、其 READ 转去集群，之后再被前一段的过冲取回来时
已经没人读了（公平分只有 4 万次 refused，这也对得上它浪费更少）。过冲本身见下一小节，那里的形状让它
无处可去。
剩下的 4 万次 refused 推断是每条前沿手里那个尾块造成的过订
（份额 × 前沿数 = 预算整好，当前块再加上去就超；这条归因没有单独测）。不为它做修正，依据是
607 对 401 这个差距本身就小。
**8 GiB 两格的计数器逐字相同**（64000/125–126/400–401/2048/0/0）——份额在那里不生效（8192/64 =
128 MiB > 窗口），这是"新代码在不生效时中性"的对照。
⚠️ **绝对吞吐在这台箱子上测不出来**：同一配置两轮摆动 67%（1077 vs 1795 MiB/s 聚合，宿主上有
租户占满 192 核）。所以上表用计数器和**同一轮内的流间离散**作证据，不报聚合 MiB/s。
现场那个区间也没复现：按现场报告的数字，它的数据集是预算的 164 倍（164 GiB / 1 GiB），被拒的块
捞不回来；这里数据集 8 GiB，先到先得
靠 `unissue` 重试 286267 次最终也把块都取回了（命中率还有 94%），测到的是较轻的"重试 churn"区间。

**没被服务的预取**（`wasted_bytes`；现场报的"每轮加载浪费约 2.2 GiB"就是它）。"过冲量按窗口缩放"
原来是推断，现在由单测钉住：

- 一条前沿**停在文件中间**时，浪费 = 它当时正在读的前方，也就是 `read.clamp(块, 份额)`：run 比份额长时
  就是**份额**（流少时份额 = 窗口），run 比份额短时就是**它自己读过的那么多**，而且**下界是一块**。
  `a_run_that_stops_mid_file_wastes_what_it_read_ahead_and_no_more`（读了 96 MiB，独占 → 整窗 64 MiB）、
  `the_overshoot_of_a_crowded_front_is_its_share_not_the_window`（64 条前沿、这条只读 32 MiB → 16 MiB
  份额；同一条测试在"上界换回窗口"的消融下是 32 MiB，正是 run 长度而不是整窗，这就是 ramp）。
  **头触碰那种形状落在下界上**：safetensors 第一遍每个张量头读 2–4 MiB 就跳走，过冲约一块（4 MiB），
  降份额救不了它 —— 只有块大小和 `--prefetch-min-run-bytes` 的门槛管得着。
- **读到 EOF 不浪费**：计划被 `file_size` 夹住（`a_reader_that_reaches_the_end_of_the_file_wastes_nothing`；
  去掉那个 clamp 连 `dispatch.rs:212` 的 `size - block` 都会下溢）。所以浪费来自"读者只取自己那一段"
  （TP rank 读自己的切片、safetensors 先碰每个张量的头），不是顺序读本身。
- 于是比例 ≈ min(run, 份额) ÷ run：run ≥ 份额 时是 份额 ÷ run（下面两腿就在这个区间），run < 份额 时
  趋近 100%、并被"至少一块"顶住 —— 所以**比例高只说明读者取的段短**。实测（本机 loopback、无注入延迟、
  8 个 1 GiB 文件各一个读者、每条 run 读完即关、每腿新起守护进程、同一份数据）：

| 腿 | 预算 | 份额 | 每条 run | fetched | wasted | wasted_pct |
|---|---|---|---|---|---|---|
| A | 1024 MiB | 64 MiB（= 窗口） | 512 MiB（半个文件） | 4484 MiB | 372 MiB | **8.2%** |
| B | 64 MiB | 8 MiB | 512 MiB | 4116 MiB | 114 MiB | **2.7%** |
| C | 64 MiB | 8 MiB | 1024 MiB（整个文件） | 7748 MiB | 0 | **0.0%** |

  **绝对量预测不了，只有比例可比**：① 份额随别的读者来去变（`forget` 在 close 时就把前沿撤掉，8 个 dd
  不同时结束，最后收尾那条的份额又回到整窗，错开的上界 64 × H₈ ≈ 174 MiB 正好框住 B 的 114 MiB）；
  ② 文件关闭时仍在取的块两个计数器都不计（`a_block_still_in_flight_when_its_file_closes_is_in_neither_counter`），
  这是 A 的 372 MiB 低于 8 × 64 的**推断**（机制确实如此，每个读者约 17 MiB 这个量没单独测）。
  C 这一腿同时说明空闲清扫在这些形状里不是浪费的来源（refused 6488、misses 689，wasted 仍是 0）。
- 计数器因此有了分母：10 s 那行加 `fetched_mib` 与 `wasted_pct`（= wasted ÷ fetched，截到一位小数），
  `used_mib` 改名 `held_mib`。绝对 `wasted_mib` 随窗口、随读的总字节等比变化，跨口径不可比 —— 现场那
  2.2 GiB 是**占它读的 164 GiB** 的 1.3%，而这个计数器的分母是 fetched，被拒的块走集群、不计 fetched，
  所以同一个挂载打出来的 `wasted_pct` **只会 ≥ 1.3%**（现场数据集是预算的 164 倍、被拒很多，可能高不少）；
  而"`used_mib=0` 说明计数器没接上"这个误读也是这一行的名字招来的（它是 gauge，读者散了就归零，和
  "从没预取过"长得一样）。`wasted_pct` 自己的三条读法：`0.0` 是"不到千分之一"不是零；它是自挂载起的
  累计量，一次坏加载会被长期干净的历史摊薄；分子分母的记账时刻不同（fetched 在完成时，wasted 在清扫、
  关闭或换代时，最多晚 5 s），所以加载途中打出的那行偏低。
- **少浪费的代价量过了：本机量不出吞吐差，代价在另外两列**。同一个集群、同一份数据（8 个 2 GiB
  文件、每个读者取前 1 GiB）、同样的读法，只改预算，A/B 交替三轮（A B B A A B，免得机器漂移对上
  某一臂）：

| 腿 | 份额 | wasted_pct（三轮） | 聚合 MiB/s（三轮） | waits | misses | refused |
|---|---|---|---|---|---|---|
| A | 64 MiB（预算 1024，从不被拒） | 3.2 / 4.8 / 4.0 | 1964 / 4249 / 3779 | 1629 / 809 / 913 | 8 | 0 |
| B | 8 MiB（预算 64，一直在拒） | 1.0 / 1.4 / 1.4 | 3558 / 3628 / 3895 | ~3880 | 466–505 | 6000–6500 |

  浪费降到约 1/3，吞吐中位数 3779 对 3628（4%），而 A 自己三轮就摆了 2.2 倍（1964 那腿是写完数据
  后的第一腿），所以**这台箱子上代价测不出来**。但深度的损失在计数器里是确定的：等在途块的读多约
  4 倍，彻底落空的读从 8 次变成约 500 次，外加约 6000 次接纳被预算挡掉。loopback 上一次落空只值
  几十微秒，所以不显形 —— 1–2 ms RTT 的现场，这些就是吞吐本身（预取开关 0.41 → 1.6 GB/s 量的正是
  它）。另一侧的代价是内存：同样这两档预算，早先那组 1 GiB 文件的腿记到守护进程 VmHWM 752 MB（A）
  对 196 MB（B）。
- **结论：不为它改预取策略**（用户 2026-12-11 的需求四"先复核再决定"）。浪费就是深度的价格 —— 单流
  0.69 → 1.7 GB/s 买的正是这个在途窗口；要降只有两条路：降份额（公平分已经在做：64 条前沿时 64 → 16 MiB）
  或让读者读得更长，而把窗口压到份额以下是直接拿吞吐换。1.3% 不值得换。

**只数在预取的前沿**（`Front::prefetching()`，与 `on_read` 的门槛同一个谓词）是评审发现的：`Front`
在门槛**之前**就建好了，所以 4K 随机读的文件会各维持 16 条不取任何块的前沿，旁边顺序读者的份额被
它们摊薄（4 个这样的文件把整窗压到约 15 MiB），而改动前它拿整窗。

守卫：`prefetch.rs` 单测 28 条（判定、随机读不触发、窗口放大、已读记账、跨块拼接、等待与唤醒、
失败、`Admitted` 丢弃释放、`unissue`、两层 generation、预算、短尾块、空闲清理，以及预算份额压住
窗口、陈旧前沿不占份额、不预取的前沿不占份额，和上一小节那四条浪费 + `wasted_pct` 的口径表）；`scripts/fuse_page_cache.sh` 的 PREFETCH（
两层 generation 检查一起消融时变红）。份额那三条的消融各自独立，每次只红自己那条：把上界换回
`window_bytes()` → `a_fronts_window_is_capped_by_its_share_of_the_budget` 红（64 MiB 对期望的
48 MiB）；去掉时效过滤 → `a_front_nobody_has_read_for_the_idle_time_takes_no_share` 红（112 MiB
对 160 MiB）；把 `prefetching()` 从计数里去掉 → `fronts_that_are_not_prefetching_take_no_share` 红。
浪费那两条也各自可证伪：同一个"上界换回 `window_bytes()`"还红
`the_overshoot_of_a_crowded_front_is_its_share_not_the_window`（32 MiB 对 16 MiB —— 那条前沿只读了
32 MiB，所以过冲是 32 不是整窗），去掉 `.min(file_size)` 红 `a_reader_that_reaches_the_end_of_the_file_wastes_nothing`
（计划越过 EOF，那个 `size - block` 直接下溢 panic）。

### 新 inode 的属主（`meta::Creator`）

CREATE / MKDIR / SYMLINK 带请求者的 uid、gid（`ops.rs::caller` → `FsRequest` 的 `by`），存储路径用
`dir::{create_at,mkdir,symlink}_by`，委托目录的本地路径（`local.rs` 的 `create` / `make_dir`）同样调
`meta::new_owner`。以前一律取守护进程的 uid（root）：`--allow-other` 时普通用户建的文件归 root，挂载有
`default_permissions`，内核按存储的属主判权限，用户连自己刚建的文件都写不了、touch 不了；root 拥有的
新文件还保留请求的 setuid/setgid 位。设置组 ID 的目录按 Linux `inode_init_owner`：子项取目录的组，新目录
保留该位，非组员（非 root）建的组可执行文件去掉 S_ISGID；请求里没有附加组，只靠附加组入组的用户也会被去掉
（偏安全）。读父目录属性走目录属性缓存（`--dir-attr-ttl-ms`），只在请求者建时读。守卫：
`crates/manager/tests/fuse_owner.rs`（真挂载，守护进程 root、`setpriv` 以 nobody 建文件 / 目录 / 链接 / 委托
目录里 10 个文件与目录、在 2777 目录里建；消融红：存储路径不带请求者、本地路径不带请求者）。

### 打开计数（`FsState::open_here`）与租约槽位分开

本挂载对一个文件开着几个 fd 记在 `open_here`（各分片共享；Open / Create 成功时加，RELEASE 减，委托目录的批交接
时按本地文件的 fd 数加）。"文件在本挂载开着"只看它（或租约槽位，给没有 fd 的 Python / S3）：unlink 记进
`unlinked_open`、墓碑清扫和 segment 垃圾清扫跳过、最后一次 close 回收，都以它为准。槽位不能当这个用：长轮询丢失
删 READ 槽位、心跳答未持有也删、已撤销的槽位在第一次 close 就删，之后本挂载自己的 unlink 把开着的 fd 下的数据回收
掉（复现：读 fd 跨一次分区服务器被杀导致的轮询失败，unlink 后读到 not found）。别的客户端在本挂载租约丢失后的
unlink 仍会回收它（租约本身的语义，未改）。测试 `crates/manager/tests/fuse_lease_unlinked_open.rs`，消融见 fs CLAUDE.md。

### `FuseLease` 按角色计数（writer_refs / reader_refs）

**同一个文件可以同时被本挂载的一个写 fd 和一个读 fd 打开**，所以 `held_leases[ino]`
两个 refcount 分开记：`O_WRONLY`/`O_RDWR` 记 `writer_refs`，`O_RDONLY` 记
`reader_refs`；`mode` 记的是**本挂载当前在租约所在分区持有的最强租约**。

这是 ffmpeg 的 MP4 faststart 形状：`shift_data()` 写 trailer 时**保持写句柄**、再以
`O_RDONLY` 重开同一文件搬 moov。以前每个 ino 只有一个 `mode` 槽，Open arm 的
`slot.mode != req_mode` 把第二次 open 拒成 EBUSY（`err_to_errno` 的
"lease mode mismatch" 臂），ComfyUI SaveVideo 保存 mp4 **必然**失败。分区侧从来
允许这个组合（`acquire(READ)` 无条件插 readers，只有**别的 client** 的 writer 才
WriteConflict）——拦截完全发生在挂载侧的簿记里。

- **Open**：`req=READ` 且本挂载已持租约 ⇒ 只 bump `reader_refs`，**零 RPC**（本挂载
  自己的写路径维护缓存一致性，分区不需要知道）；`req=WRITE` 且 `writer_refs==0`
  （读 fd 已开、第一个写者到来）⇒ `acquire(WRITE)` **升级**（同 client 幂等，
  granted 则更新 mode/epoch；别的 client 持写者才 Conflict）；同角色再开只 bump。
  Granted 一律走 `entry()` 合并而不是 `insert`——upgrade 时槽里已经有读 fd 的计数，
  覆盖会把它们忘掉，之后那些 fd 的 RELEASE 会把计数减到 0、在 fd 还开着时把租约还掉。
- **Release**：内核在 RELEASE 回传该 fd 的 open flags（`ops.rs` 以前丢掉了），据此
  决定减哪个角色。`writer_refs` 1→0 而 `reader_refs>0` ⇒ **降级**：先 flush，再
  `lease::release` + `lease::acquire(READ)` 重注册为读者。不降级的话，一个活过写进程的
  `tail -f` 会一直占着该 inode 唯一的 writer 槽，把别的挂载的写者挡在 EBUSY 外面。
  revoked 的槽整个丢弃、**不降级**（分区已经把 inode 给了别人，再 acquire 等于复活
  已经不存在的状态）。
- **⚠️ flush 失败就不降级**（`deferred_flush_err.is_none()` 是降级的前提条件之一）。
  写租约正是让本挂载"剩下的脏状态"能安全重试的东西，而 flush 失败会剩下不少：
  `flush_inode` 在 `write_region` **之前**就把 `wb.len` 清零，所以字节没了而 `dirty`
  还在、`meta.size` 仍然覆盖着它们；之后 periodic sync、读 fd 自己的 FLUSH 与 RELEASE
  每一次都会再 put 一遍这个 size。带着这些把 writer 槽还回去，另一个挂载就能拿到写者、
  追加、然后被本挂载那个陈旧的小 size 盖在上面——再往后一次 grow 的 `clean_beyond_eof`
  会把超出该 size 的 extent 删掉。所以 flush 失败时**保持写租约**（等同改动前行为）：
  槽在最后一个读 fd 关闭时归还（那次 RELEASE 会再 flush 一遍），在那之前 `mode` 保持
  WRITE，重试的 put 照样带租约而不是 ANON。消融：去掉这个条件，
  `system_fuse_release_best_effort.rs` 的 `a_failed_last_writer_flush_keeps_the_write_lease`
  变红（第二个 client 的 `acquire(WRITE)` 从 Conflict 变成 Granted）。
- **两个字段答两个不同的问题，别混**：`check_write_allowed` 问"本挂载还有没有打开的写
  fd"⇒ 看 `writer_refs>0`；`write_lease_for` 问"本挂载在分区那边**还持不持有写
  租约**"⇒ 看 `mode == WRITE`。二者恰恰在要紧的时候分叉（flush 失败后 fd 没了但租约
  故意留着）。`mode` 因此是**有承载力的状态**，不是 refcount 的复述：release 成功的那
  一刻立即改成 READ（在重新 acquire 之前，免得 acquire 失败还留着一个已经不属于自己的
  声明）。`compute_release_action` 多返回一个 `downgrade_to_read`，`must_flush` 增加
  "最后一个写 fd"这一条；`last_writer` 用 `writer_refs == 1`（不是 `<=1`，否则一次
  漂移会换来两次白跑的 RTT）。
- **降级中间那个窗口的已知良性竞态**：`release` 与 `acquire(READ)` 之间若心跳恰好落在
  中间，且本 client **不在**分区的 readers 里（Create 或 Open(W) 起手、从未 acquire
  过 READ 的历史），心跳会拿到"未持有"并把本地条目删掉，随后 Granted 分支的
  `get_mut` 找不到条目 ⇒ 分区侧留一个读租约而本地无记录，按 TTL 自己过期。升级
  历史（先 READ 后 WRITE）下本 client 仍在 readers 里，心跳返回 Renewed，碰不到这条。
  只丢一次 RTT 与一个 TTL 内的幽灵读者，不影响正确性，故不加防御代码。
- **PyO3 `autumn.Fs`**：`acquire(ino, mode)` / `release(ino, mode="w")` 也按角色记
  （`release` 因此多了 mode 参数），但**绑定没有降级逻辑**：`release("w")` 在还有读者
  时只减计数、不通知分区，写者槽留到最后一次 release。绑定是 headless 的显式
  lease API，没有内核 fd 生命周期，也没有 in-tree 调用方。`acquire` 与挂载的 Open
  同规则：本会话已持有足够强的 lease（读请求、或已有写者）时只加引用、不问分区、
  不改 mode 和 epoch；以前持写再 `acquire("r")` 会把 mode 降成 READ，之后的写不带租约。
  手动 `heartbeat()` 拿到"未持有"走与后台心跳同一个 `lease_tasks::lease_not_held`。
- 测试：`dispatch.rs` 的纯函数状态机（dual-open / 降级 / revoked 不降级 /
  faststart 全序列）+ `crates/manager/tests/fuse_lease_1.rs` 的真集群
  `fuse_write_open_then_read_open_in_same_mount_coexist`、
  `fuse_last_writer_close_downgrades_and_frees_the_writer_slot`、
  `fuse_remote_reader_coexists_with_a_local_dual_open_and_sees_writer_closed`（消融：把
  `slot.mode != req_mode` 拒绝加回去，前两条都红，报的正是 "lease mode mismatch"）；
  flush 失败不降级由 `system_fuse_release_best_effort.rs` 的
  `a_failed_last_writer_flush_keeps_the_write_lease` 钉住（杀 PS 造真实 flush 失败）。
  真实挂载侧：两个挂载点跑 `ffmpeg -movflags +faststart` + 降级观察（守护进程要
  `RUST_LOG=info` 才看得到 `lease downgrade: writer slot released` 那行；T1–T3 区分不了
  "角色恒为 READ"，只有第二个挂载拿到 writer 槽才证明 RELEASE 的角色真的接对了）。

### 内核缓存失效只在 `autumn-fuse-inval` 线程上发（`inval.rs`）

`Notifier::inval_inode` 是对 `/dev/fuse` 的**同步** write(2)，内核处理它时要锁住该
inode 的每一个缓存页（`invalidate_inode_pages2_range`）。预读中的页一直锁着，直到
对应的 FUSE_READ 被应答——而**每个** FUSE_READ 都要先经派发线程 `prepare`（读池只
接 `execute`）。所以在派发线程上发这个 write，就是自己等自己：读者 D 状态、挂载点
从此不再应答任何请求（FUSE 没有超时）。以前就是这么发的（lease 轮询任务与 Open 臂
都在派发 runtime 上直接调闭包）。

实测（`scripts/fuse_inval_deadlock.sh`，修前二进制）：第 1～2 个 WriterClosed 事件就
卡死，`autumn-fuse-com` 线程停在 `folio_wait_bit_common`（D），读者同样；
`--read-io-threads 0` 和默认 4 都一样。修后同一脚本 90 s 各跑过 ~23 万个事件、
~250 轮整文件校验，零卡顿、字节全对。

- **怎么才会有被锁的缓存页**：所有读都走页缓存（见「页缓存」一节），`cat`、`pread`、
  mmap 缺页的预读页都会被锁。脚本的读者用私有映射反复缺页并在每轮之间丢缓存，让同一时刻
  处于预读中的页尽量多。
- **形状**：派发 runtime 只把 ino（或委托目录丢失改动时的 `(父目录, 名字)`，`Inval::Entry` → `inval_entry`，结果只记日志）
  塞进 std channel；专用线程调 `inval_inode`，在那里阻塞
  无害（派发线程空着，能去应答持锁的那条读）；每个结果按序经 futures channel 回到派发
  runtime，由 `record_results` 写 `notify_inval_failed`（失败置 sticky、成功清除；内核没有这个 inode 或名字时
  fuser 的 `send_inval` 已答 Ok）。
- **不许等失效落地再应答请求**：在 handler 里 await 结果，等于把派发循环挂住——跟阻塞
  write 把线程挂住是同一个死锁。所以 Open 臂对 sticky ino 的重试是**只入队**，结果
  以后再清 sticky；以前那句"retry succeeded on Open"的同步判断因此移到 `record_result`。
- 线程不 join：所有 sender 丢掉、结果流丢掉或 `InvalGate` 关闭时自然结束。
- **普通 `umount` / `fusermount3 -u` 之后 `main` 自己发 Destroy。** 派发循环只在收到
  Destroy 或 channel 关闭时退出，而 `session.run()` 返回时还有三个 sender 活着（`main`
  里的 `bridge.tx`、Session 里 `AutumnFs` 的那份、信号线程停在 `sigwait` 里握着的那份），内核对非 fuseblk 挂载也
  不发 FUSE_DESTROY——于是 `compio_handle.join()` 永远等，进程在没有挂载的情况下每 30 s
  跑一次 `periodic_sync`（实测卸载后 10 s 仍在）。现在 `session.run()` 返回后先
  `bridge.tx.unbounded_send(Destroy)` 再 join。测试：
  `crates/manager/tests/fuse_umount_exit.rs`（`--features fuse-tests`；真挂载，需要
  `/dev/fuse` + `fusermount3`，且先 `cargo build -p autumn-fuse`——它跑的是 target 里的二进制）。
- **退出前必须先关 `InvalGate`（SIGTERM / SIGINT，`main.rs::shutdown_on_signal`）**。
  notify 正等着预读页时整个进程被杀（默认动作一次杀光所有线程），能应答那条读的线程都死了，
  等待的线程不可中断，而 `/dev/fuse` fd 要等**所有**线程退出才释放（释放才会 abort 连接、
  才会放开那页）——守护进程成僵尸、挂载点背后没有服务（AutoUnmount 注释里描述的
  形状），线程停在 `fuse_reverse_inval_inode → invalidate_inode_pages2_range →
  folio_wait_bit_common`。实测：不带处理的构建，负载中 SIGTERM 10 轮留 4 个僵尸。
  所以两个信号在任何线程创建之前被屏蔽（线程继承掩码；挂载本身不建线程，fusermount3
  帮手进程自己屏蔽全部信号），由 `autumn-fuse-signal` 线程 `sigwait` 独占，顺序是：
  ① 关 gate——失效线程在每次 notify 期间持锁，拿到锁就等于在途 notify 已被应答
  （session 循环和派发线程这时都还在服务），之后不再发新的；② 给派发线程发 Destroy
  （flush 脏 inode）并等它结束；③ lazy 卸载；④ `process::exit`，关掉 `/dev/fuse`，
  仍开着文件的进程随连接 abort。同类负载的单集群多轮复验：不带处理 10 轮 4 僵尸，带处理
  20 轮 0；提交的脚本 8 轮全过，不带处理的构建在第 1、2 轮即失败。
  代价：启动阶段（连集群 + 等 ready，最长约 60 s）收到的 SIGTERM 要等启动走完才退出——
  Destroy 只在派发循环里被消费；这期间还没有 lease 任务、不会有 notify 在途，宽限期到了
  被 SIGKILL 也是干净的。第二个 SIGTERM 不起作用（信号一直屏蔽，只 `sigwait` 一次）。
  **SIGKILL 跳过这一步，照样会留僵尸**（被杀时刻有预读中的页缓存页才会，任何读都可能），只能 `echo 1 > /sys/fs/fuse/connections/<minor>/abort` 清。
- 测试：`inval.rs` 单测钉"invalidator 不等 notify 就返回"（notify 只在调用返回后才被放行，
  内联就会等满超时并报错）、结果保序、失败/成功对 sticky 集的作用、"关 gate 会等在途
  notify 且之后不再发"（把放锁挪到 notify 之前即变红）；端到端是那个脚本（需要真挂载，
  不能进 cargo test），它的 TERM 段在竞争进行中连发 `TERM_ROUNDS` 轮 SIGTERM。

## 配置（CLI）

`autumn-fuse` 自己的启动参数（也在 `autumn_params::fuse::FuseParams` 里）：`--manager`（default `127.0.0.1:9001`）、`--mountpoint`、
`--credential-file`（authz 保护 `fs/` 时必需；`<principal>\n<hex>`，覆盖不到 `fs/`
则 fail-fast）、`--allow-other`（default false）、`--transport`（`tcp`/`ucx`，须与
cluster 一致）、`--direct-read`（default true）、`--host`（租约身份，默认本机 `gethostname`，
不读 `HOSTNAME` 环境变量）。

可调参数来自 `crates/params/src/{fuse,fs,client}.rs`：`main.rs` 把这三组
一起交给 `autumn_params::parse_or_exit`（`--help` 列出全部），未知参数、越界或缺值
exit 2。fuse 自己的一组（进程级 `autumn_fuse::params()`）：`--read-io-threads`（4；`0` =
全部读留在派发线程）、`--prefetch-mem-mb`（1024；`0` = 关预读，需要读线程池）、预读的
`--prefetch-block-bytes` / `-window-bytes` / `-front-tolerance-bytes` / `-min-run-bytes` /
`-max-fronts` / `-idle-secs`（4 MiB / 64 MiB / 2 MiB / 3 MiB / 16 / 5 s；`-window-bytes` 只是
前沿少时的上限，见「守护进程预读」的预算份额。`cross_check` 要求 `prefetch-mem-mb ÷ max-fronts
≥ block`，默认 1024 ÷ 16 = 64 MiB ≥ 4 MiB；预算低于 64 MiB 时启动即 exit 2）、`--attr-ttl-secs`
（内核 `attr_timeout` / `entry_timeout`，30 s；`negative_timeout` 5 s 不可调）、
`--max-background`（64，拥塞阈值取其 3/4）、`--reply-timeout-secs`（每个请求的应答期限 30 s，
到点答 EIO）、`--meta-shards`（16，请求分片数，见「请求分片」）、`--dir-attr-ttl-ms`（1000，目录属性
缓存，0 = 每次读，见「每个小文件的串行往返」）、`--write-behind`（关）及其 `-files` / `-bytes` /
`-delay-ms`（64 / 64 MiB / 2 ms，见「write-behind」）、`--dir-delegation`（开，见「目录委托」）、
`--dirty-sync-secs`（周期脏 inode sync，30 s）、`--cluster-ready-timeout-secs`（60 s）、`--readahead-kb`（2048，挂载后写一次内核预读窗口，
`0` = 不写，失败只 WARN，见「预读窗口」）。
预读块大小只在启动时定：块号 = 偏移 / 块大小，运行中改会让已发出的块错位，故不是
runtime 参数。

`--read-io-threads` 的依据：派发线程是单线程，四个以上并发读时它满核
成了天花板；0 / 2 / 4 线程时 8 个并发读 2211 → 3705 → 4763 MiB/s（8 个独立 CLI 进程同
文件 5466），4 线程约 87-99%，更高未测。缓冲池整个进程共用
（`--ucx-regpool-cap-bytes`，默认 16 GiB），每个线程认领一块（64 MiB），UCX 下计入
RLIMIT_MEMLOCK。

## 关键依赖文件

| 文件 | 用途 |
|------|------|
| `crates/fs/` | 文件系统本身（`autumn-fs`）|
| `crates/rpc/src/server.rs` | Dispatcher 模式参考（bridge 设计）|

## statfs — 放大率是量出来的，不是假定的（`statfs.rs`）

`df -h <mountpoint>` 的 `Statfs` 调 `state.client.cluster_df()`（`MSG_CLUSTER_DF`
聚合快照），映射在 `statfs.rs`，一个字节的物理代价**从集群当前的实测放大率来**：
`physical_used / logical size`，即 EN 自报的 extent 文件长度除以去放大的逻辑字节。

三个量统一用逻辑字节（一份拷贝）：
- `used` = `logical_stored + logical_open_tail − logical_wal_debt`（去放大、扣死字节）。
  是**全集群**的，不只本挂载。
- `avail` = `raw_free` 除以实测放大率。
- `size` = `used + avail`，所以冷数据转 EC 后它会变大，同 CephFS 的 `MAX AVAIL`。

**挂载看到的就是整个集群的空间，这是定下来的，不是缺口**（用户 2026-12-15："fs 命名空间配额
不做，让 fs 看到的就是整个集群的空间"）：空闲空间在命名空间之间根本没有划分，`fs/` 和 kvc 抢
同一块盘，所以没有配额就不存在"这个文件系统的容量"——`used` 含别的命名空间、`avail` 是整个池子
的。没设目录配额的 CephFS 同样报池子。按命名空间的用量（F-NS-USAGE）仍在做，但那是给 kv 和
运维看的，不是给这里的 `df`。

**也不按"最先填满的节点"算**：一个字节的每份拷贝要占一个不同的节点，所以一个节点最多持有它
的一份，能装下的精确条件是 `单价 · S ≤ Σ min(free_i, S)`（Ceph 的 `MAX AVAIL` 按最先填满的
OSD 推算就是这个）。`Σ free ÷ 单价` 只在各节点空闲均匀时与它相等，不均匀时偏高——3 个 EN、
RF3、空闲 (10 TB, 1 TB, 1 TB) 时报 4 TB 而实际只能再写 1 TB。**不修**（用户 2026-12-15：
"因为是内部服务关系不大"）。每个节点的空闲就在 `ClusterDfResp.per_node[].free` 里，要改随时能改。

**为什么不写死 3**：副本数是 `autumn-op bootstrap --replication N+0` 定的，每条流各一份
（`MgrStreamInfo.replicates`，`N >= 1` 即合法），EC 形状还能按流单独改。写死 3 时
`--replication 1+0` 的集群被藏掉三分之二的空闲，`5+0` 的被高报 1.67 倍。纯副本集群实测
放大率精确等于 N。

**分子为什么不是 `autumn-op df` / dashboard 的 `raw used`**：那是 statvfs 口径，答的是"盘有
多满"（邻居的字节也算），对它自己的问题是对的；放在这里会被读成"我们自己一个字节的代价"。
EN 数据目录与别的负载共用时两者差得极远（见下表旁注）。`raw_free` 两种算法下都是 statvfs，
所以邻居占掉的空间本来就不在里面了。代价：GC 打洞后文件长度不变，`physical_used` 因此偏大，
方向偏保守；放大率有下界 1，否则 GC 截断过的 extent 会让 `avail` 超过背后的容量。

**只有完整的快照才定价**：某个 EN 这一 tick 没答 `df` 时，它的字节不进 `physical_used`、
它的空闲也不进 `raw_free`（`recovery.rs` 的 df 循环把它 `continue` 掉，只往 `per_node` 里塞
一行 `online: false`），而 manager 的逻辑扫描是按 extent 全算的、不看谁持有。于是残缺快照拿
短的分子除完整的分母，**把单价定得比实际便宜**，`avail` 偏高——正是原来那版"绝不高报空闲"
要防的方向。实测（3 EN、RF3、写 512 MiB，杀掉一个 EN）：`physical_used` 1.0 GB / logical
512 MB，单价 3.0 → **2.0**，`avail` 报 390.7 GB，而按 RF3 实际装得下 260.5 GB（改前的
`raw_free/3` 恰好就是这个数）。所以：单价只从**每个 `per_node` 都 `online`** 的快照取并记住，
残缺快照按**上一次完整快照的单价**算它自己的 `raw_free`——节点掉了 `avail` 就跟着变小，而不是
变大。从没定过价就照上一次答出来的三元组答（`recall`），一次都没有就报全 0。
守卫 `a_silent_node_does_not_make_the_price_look_cheaper`（消融 `whole = true` 即红：报 4 TiB
而不是 8 TiB÷3）。定价判断是纯函数 `decide(df, last_price)`，进程级状态只有 `map` 碰。

**已知代价**：它是存量数据的平均，不是下一个字节的边际代价——新数据一律先按 `replicates`
落进 open extent，转 EC 在 seal 之后，所以数据大都已转 EC 的集群会把空闲报多，上限
`replicates ÷ ((K+M)/K)`。要边际代价就得拿到每条流的 `replicates`，客户端面没有任何消息
带它。

**已知缺口（推断，未复现）**：分子分母是两个时钟上采的——`physical_used` 每 2 s 的 df tick
一次，但多 shard 的 EN 里非 0 号 shard 每 60 s 才把自己的字节交给 shard 0（ops.md「Cluster
capacity」）；`logical_stored` 只在整圈扫描结束时发布，`logical_open_tail` 来自 30 s 的 PS 探测。
写入猛的时候两半各自滞后，误差直接进 `avail`；最坏形状是多 shard 集群里分子滞后到低于分母，
单价撞到下界 1，`avail` 变成整个 `raw_free`。`ClusterDfResp` 带着 `last_update_ms` 和
`logical_last_update_ms` 就是给消费者看这个偏斜的，这里还没用。要查先只加日志（打两个年龄和
算出来的单价），别先加兜底。

**manager 的只读扫描还没出逻辑量时**（`logical_stored + logical_open_tail == 0`，例如刚
换主）这份快照自己没有因子可算。**定过价就用上一次的单价，两半都用**：`used =
physical_used ÷ 单价`、`avail = raw_free ÷ 单价`（死字节没扣，`used` 略偏高）；不记住这个
三元组。原来这一支不看有没有单价、直接报物理口径，于是有数据的 RF3 集群在换主后的窗口里
`avail` 跳成 3 倍——正是残缺快照那段要防的方向（评审发现）。只用单价算 `avail` 不够：
`used` 来自逻辑量，是 0，装着数据的集群会显示成空的。**从没定过价**才报物理口径的池子
（`physical_used` / `raw_free`），仍是 autumn 自己的字节，不是邻居的。

**实测**（本机，TCP，EN 数据目录在 /data05 上、与别的负载共用 2.9 TiB；挂载上写
8×64 MiB = 536,870,912 字节）：

| 布局 | 实测放大率 | `df` avail | `df` used vs `du` |
|---|---|---|---|
| 3 EN，`--replication 3+0` | 3.0000 | 419,530,625,024＝`autumn-op df` 的 `writable_low_3x`，逐字节相同 | 536,883,200 对 536,870,912（+12 KB 元数据） |
| 1 EN，`--replication 1+0` | 1.0000 | 420,607,344,640＝整个 `raw_free`（改前报 1/3） | 同上 |
| 4 EN，日志/行 EC 3+1，写 3 GiB | 3.0000 | 548,635,103,232 | 3,221,282,816 对 3,221,225,472（+56 KB） |

旁注：同一批数据上 `autumn-op df` 的 `raw_amplification` 报 4,182×–6,256×、`WRITABLE(est)`
报 375 MB——那就是 `raw used` 分子在共用盘上的样子。

第三行**没有测到转换后的放大率**：3 GiB 分散在 4 条 lane 的 open tail 里，manager 自己报
`sealed=1.9 KB + open=3.0 GB`，没有 sealed extent 就没有可转的。要测得让每条 lane 写过
`--max-extent-size-bytes`（最小 1 GiB）使日志滚动，还要 replay floor 越过那个 sealed extent
（manager 拒绝转换 replay 窗口内的日志 extent）。所以上面"转 EC 后会把空闲报多"是推断，未实测。

调用有界（`compio::time::timeout` 2 s）。**答不上来不编数**：重复上一次答出来的三元组
（`statfs::remember` / `recall`，进程级），从没答出过才报全 0（`unknown`）——以前回落到写死的
4 TiB / 2 TiB，长得和一个健康的小集群一模一样。`ops.rs` 里请求被丢弃/超时的那条臂同理。

文件 `size` 保持逻辑大小（副本/EC 放大对 FS 层透明）；inode 计数是常量——树的
`[0x04]next_inode` 是单调分配计数（含已删的号），不是存活 inode 数，别拿它当 `files`。
守卫：`statfs.rs` 单测（1/3/5 副本与 4+1 转换后各自的单价、死字节不算 used 但仍占容量、
静默节点不让单价变便宜、新集群报它持有的物理字节、单价下界、空快照、`size = used + avail`、
答不上来重复上一次且空快照不覆盖它、没有逻辑量的完整快照按上一次的单价算两半）。

## Restart 行为 —— EN vs PS

- **PS kill+restart**（`scripts/fuse_chaos.sh` 的 PS-kill 阶段）：分区 MIGRATE 到另一 PS，region
  重收敛后 I/O 恢复，已 sync 文件字节精确。RMW-GET-SWALLOW 窗口由
  `scripts/fuse_rmw_chaos.sh` 覆盖。
- **manager / fuse-daemon kill+restart**：`fuse_chaos.sh` 的 MGR-kill / FUSE-kill 阶段。
- **EN kill+restart**（`scripts/fuse_en_restart_chaos.sh`）：EN kill **不迁移**分区，
  stream 层把读写 failover 到存活副本。**INTEGRITY 完好** —— 4 轮 kill+restart（全 3
  EN）+ remount 验证 6 个 durable 文件（4 KiB..10 MiB 含多 extent）+ 4 个反复 RMW
  文件对 lockstep mirror 字节精确。

  **WRITE 可用性 caveat = CAPACITY 非 failover-latency bug**：EN kill 只在 cluster
  恰好 = RF（=3）EN 时 stall 写。
  - **3 EN / RF=3**：每 extent 在全 3 EN，killing 1 剩 2 healthy `< RF`，
    `select_nodes` 组不出新 3 副本 extent → all-replica-ACK append 不完成、new-extent
    alloc 反复退回死节点 → 单次写 WEDGE 到 EN 回来（实测一次 put 撞 90s CLI 超时，
    实际无界）。这是 RF=N-on-N 的真相（Ceph/HDFS 同样在 3 节点 RF=3 一个 down 时停写），
    非 autumn 缺陷。
  - **5 EN / RF=3**：killing 1 剩 4 healthy `≥ RF` → 新 extent 在 healthy 节点 alloc，
    append 透明滚过死副本 extent → **写永不 stall**（实测每 put/get < 0.1s，PS
    retries=0）。
  - READS 在任意 cluster 大小容忍一个 down 副本（min-quorum read），这就是上面 3 EN
    下 integrity 校验总过的原因。

  CONSEQUENCE：`fuse_chaos.sh` / `fuse_en_restart_chaos.sh` 跑 3 EN，验的是 EN-restart
  INTEGRITY（EN 很快重生、读全程可用），**不**测 EN-down 期间持续写（那只会撞 RF=3
  capacity wedge）。要测 EN 丢失下的写可用性须配 >RF 台 EN。单线程 fuse dispatcher +
  30s bridge `--reply-timeout-secs` 只把 stall 放大成 EIO，非成因；无需改 stream 层超时。
