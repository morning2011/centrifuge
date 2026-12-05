# 断线重连订阅交接：两种处理顺序的分析

## 1. 背景与两种方案

推送服务要调整断线重连（带 positioning/recovery 的订阅恢复）流程，争论的焦点是**历史读取、订阅确认（subscribe reply）与加入实时广播三者的先后顺序**：

- **方案 A：先把历史记录和订阅确认写给客户端，再把连接加入实时广播。**
  即 `读历史 → 写回复（含恢复的发布）→ addSubscription 进 hub`。
- **方案 B：尽早加入广播，等确认发出后再交接积压消息。**
  即 `先开缓冲并 addSubscription 进 hub → 读历史 → 合并缓冲 → 写回复 → 再把缓冲的实时发布按序交接给客户端`。

结论先行：**方案 A 在本代码库的 PUB/SUB 语义下无法保证不丢消息，不可用；方案 B 是当前实现（`internal/recovery/sync.go` + `client.go` / `client_map.go` 的订阅流程），也是唯一能保证连续性的顺序。** 下面用实际代码说明原因。

---

## 2. 当前实现（方案 B）的实际流程

核心同步原语是 `internal/recovery/sync.go` 的 `PubSubSync`，每个 `Client` 持有一个实例（`c.pubSubSync`）。一个频道的订阅分三个阶段（见 `sync.go:10-37` 的文档注释）：

| 阶段 | 区间 | 到达发布的处理 |
|---|---|---|
| 阶段 1（collecting） | `StartBuffering` → `ReadBuffered` | 带 offset 的发布被**收集**，供之后与历史合并；无 offset 的发布直接丢弃（`sync.go:156-159`） |
| 阶段 2（queueing） | `ReadBuffered` → `StopBuffering` | 发布（含无 offset 的）被**入队**，此时订阅尚未提交、回复尚未写完 |
| 停止后 | `StopBuffering` 返回 | 队列里的发布按序写出，之后的发布走正常广播路径 |

客户端订阅的实际调用顺序（`client.go` 的 `subscribeCmd`）：

1. **`StartBuffering`（或无 positioning 时 `StartQueueing`）—— `client.go:5272-5278`**，在 `addSubscription` **之前**。注释明确要求：“It must be called before the subscription is added to the hub, so that no publication for it is missed.”（`sync.go:100-104`）。
2. **`addSubscription` 进 hub —— `client.go:5303`**。连接从此能收到该频道的广播，但广播进来后命中 `writePublication` 里的缓冲分支（`client.go:5998-6011`），被 `SyncPublication` 接管，**不会直接写到连接**。
3. **读历史 / stream top / cache recover —— `client.go:5382-5489`**。这是可能很慢的一次 broker/Redis 调用，但它运行在该连接自己的命令处理 goroutine 上，不持任何 hub 锁。
4. **同步点 `ReadBuffered` —— `client.go:5494`**：拿回阶段 1 收集到的发布，剔除历史读取已经覆盖的 offset（`pub.Offset > offset` 才保留，`sync.go:248-252`），同时切入阶段 2。
5. **`MergePublications` 合并 —— `client.go:5506`，逻辑在 `internal/recovery/helpers.go:39-80`**：排序、去重、把被 tags filter 过滤的 offset 记为可跳过，然后严格校验合并后的流是否从读取位置 `readOffset` 连续无缺口（`continuesFrom`，`helpers.go:84-104`）。
6. **写订阅回复 —— `client.go:5602`（`writeEncodedCommandReply`）**，恢复的发布随回复一起发出。
7. **`commitSubscription` 提交 —— `client.go:5664`**，置上 `flagSubscribed`。
8. **`StopBuffering` 交接积压 —— `client.go:5685`**：在回复已经写进连接的写队列之后，把阶段 2 排队的发布逐条经 `writePendingPublication`（`client.go:6088-6098`）检查位置并写出，然后放行后续实时发布。

map 订阅（`client_map.go:877-1163`）、connect 时的服务端订阅（`client.go:4375-4383`）、显式服务端订阅（`client.go:4662-4692`）走的是同一套三阶段顺序，只是 `StopBuffering` 的调用方不同。任何失败路径都调用 `CancelBuffering`，防止缓冲泄漏（泄漏的缓冲会永久吞掉该频道的发布，由 `TestMain` 的泄漏检查 `client_test.go:78-95` 把守）。

### 2.1 为什么历史读取期间到达的发布能完整交给客户端

完整性来自“**历史与实时两段流在时间上重叠，再用 offset 去重 + 连续性校验拼接**”：

- 缓冲在进 hub **之前**就已打开，因此一条发布只要被 PUB/SUB 送到本节点，就必然落入缓冲，不可能出现“hub 还没订阅、广播直接漏掉”的窗口。
- 历史读取看到的是 broker 里持久化的流；读取进行中到达的发布进入阶段 1 缓冲。`ReadBuffered` 以读取位置 `(epoch, offset)` 为界，把历史已经包含的发布从缓冲里剔除（避免重复投递），只留下读取位置之后的。
- `MergePublications` 把两段按 offset 排序去重，并用 `continuesFrom` 验证“缓冲的第一条恰好接在读取位置 +1”。被过滤的发布（`Time == -1` 标记）占用 offset 但不投递，缺口允许落在它们身上，其余缺口一律判失败。
- 同步点之后到达的发布进入阶段 2 队列，而回复在阶段 2 期间写出，`StopBuffering` 在回复之后才排空队列——所以**任何频道数据都不会先于订阅确认到达客户端**（AGENTS.md 中的不变量：“Nothing of the channel goes to the client before its result”）。
- **无 offset 的发布**（如不走 broker 历史的 `BroadcastPublication`）无法与历史合并：阶段 1 直接丢弃（它本来就落在同步点之前），阶段 2 正常入队、排在回复之后（`sync.go:25-27`、`sync_test.go:196-206`）。因此也不会错位。

缓冲不是无界的：所有频道的缓冲共享一个容量上限 `ClientQueueMaxSize`（默认 1MB，`config.go:160-163`），通过 `sync.go:204-213` 的 `reserve` 计数。超限时置 `pubsOverflowed`/`overflowed` 标志并丢弃内容，但**不阻塞广播**，由订阅方在同步点或 `StopBuffering` 时发现并走 insufficient state（见下节）。

---

## 3. 方案 A 为什么不可用

方案 A 的顺序是“读完历史、写完回复，最后才 `addSubscription`”。它有一个无法靠重排弥补的致命窗口：

### 3.1 历史读取与进 hub 之间存在无保护空档

设历史读取在 offset=N 处返回。在“读取完成”到“连接进入 hub”之间到达的发布 offset=N+1、N+2……：

- 此时连接**还不在 hub 里**，`subShard.broadcastPublication` 的订阅者集合（`hub.go:1207-1224`）根本没有这个客户端，广播不会投递给它，也没有任何缓冲接管。
- Redis PUB/SUB 是**尽力投递、无持久化**的，这条发布一旦在这个窗口里被 PUB/SUB 丢失（或延迟到进 hub 之后才到），没有任何机制能让客户端察觉。历史读的是读取时刻之前的流，实时流又从进 hub 之后才开始，**两段流没有时间重叠，无法去重，也就无法检测中间是否缺了 offset**。
- 客户端会带着“已恢复到 N”的确认上线，随后收到 offset=N+3，缺口要等到周期性 position check（`ClientChannelPositionCheckDelay`，默认 40s）或后续更多发布触发 offset 校验时才被发现——消息已经实际丢失，且发现严重滞后。

可能的修补尝试及其问题：

- **把历史读取挪到进 hub 之后**：仍然等价于在 hub 里有一段“订阅已存在但没人接管发布”的时间，除非进 hub 的同时就有东西接住这些发布——而这正是方案 B 的 `StartBuffering`。
- **进 hub 后再读一次历史补偿**：第二次读取与实时流之间仍需要一个“谁在前、谁覆盖谁”的交接点，仍然需要缓冲与 offset 去重，即重新发明 `PubSubSync`。
- **靠 offset 校验在写回复前兜底**：没有重叠流就拿不到“回复之后第一条实时发布”的位置，校验无从做起。

也就是说，**任何正确的顺序都必须满足“缓冲开启先于进 hub、交接晚于回复写出”**，这恰好就是方案 B 的定义。方案 A 省掉了进 hub 前的缓冲，破坏的正是正确性的前提，而不是省掉了一个可选项。

### 3.2 方案 A 还会放大慢历史读取的影响面（语义层面）

方案 A 下连接在整个历史读取期间都不在 hub。重连订阅多个频道时，每个频道都存在“回复已发、广播未接”的悬空期；客户端视角是订阅已确认，但服务端实际上还没开始为它收广播，状态认知不一致。方案 B 下连接始终在 hub 中，广播有确定的落点（缓冲或正常投递），行为可推理、可测试（`TestClientRecoveryOrderingUnderPublications`、`TestClientRecovery*` 系列）。

---

## 4. 遇到无法衔接的记录：不能继续，必须重建订阅

代码对“拼不上”的情况采取的是**失败并重建**，而不是带着缺口继续。具体触发点和处置：

1. **阶段 1 收集的发布无法合并**（`client.go:5498-5504`）：
   - 缓冲超过 `ClientQueueMaxSize`（`pubsOverflowed`），或收集到多个 epoch 的发布（`mixedEpochs`），或其 epoch 与历史读取的 epoch 不一致——`ReadBuffered` 返回 `ok=false`（`sync.go:246`）。
   - 处置：`CancelBuffering` 后返回 `DisconnectInsufficientState`，本次订阅**不产生回复**。
2. **合并出现 offset 缺口**（`client.go:5506-5511`）：`MergePublications` 的 `continuesFrom` / 连续性检查失败（说明一条发布被 PUB/SUB 彻底丢失，历史和缓冲都没有），同样 `CancelBuffering` + insufficient state。
3. **阶段 2 队列溢出**：`StopBuffering` 返回 `overflowed=true`（`sync.go:278-298`），客户端侧订阅触发 `go c.handleInsufficientState(channel, subGen, false)`（`client.go:5685-5687`）。
4. map 路径同理：`client_map.go:989-1003`、`1161-1163`；epoch 不匹配、超过 live-transition 限制时返回 `ErrorUnrecoverablePosition`（`client_map.go:967-976`）。

重建方式分两类（`client.go:5819-5845`）：

- **客户端发起的订阅**：`handleAsyncUnsubscribe` → 以 `UnsubscribeCodeInsufficient`（code 2500，`unsubscribe.go:63-67`）退订该**频道**，SDK 带着已知的 `StreamPosition` 重新订阅，再走一次完整恢复。连接本身不断开，影响面只限该频道。
- **服务端发起的订阅 / 连接级失败**：`handleInsufficientStateDisconnect` → 关闭整条连接，断开码 `DisconnectInsufficientState`（code 3010，`disconnect.go:93-99`），客户端整体重连后恢复全部订阅。

运行期已提交订阅遇到缺口（`pubOffset > nextExpectedOffset`）、epoch 变更、PUB/SUB 延迟超限，也是同样的二选一（`client.go:5909-5955`）。**核心原则是：连续性一旦无法证明，就不让客户端在一个可能有洞的流上继续。** 缺口修复（`channel_medium_gap_repair.go` 的 `GapRepair`）是节点侧在订阅者看到缺口之前先尝试从历史补洞的优化；修复失败时订阅者仍然回退到上述 insufficient state，语义不变。

---

## 5. 一个慢订阅对同连接其他频道、对同时广播的其他客户端的影响

### 5.1 广播路径从不等待订阅者

这是整个设计的硬约束（`sync.go:33-36`：“SyncPublication never waits for the subscriber. A publication is broadcast with its channel's hub shard lock held”）。链路是：

`channelMedium.broadcast`（`channel_medium.go:169`）→ `Node.handlePublication`（`node.go:907`）→ `subShard.broadcastPublication` 持 **shard RLock** 遍历订阅者（`hub.go:1204-1421`）→ 每个客户端 `writePublication` → `writeEncodedPushData` → `writer.enqueue`（`writer.go:294-313`），只做一次内存入队。

- 入队不等待网络写。真正的 socket 写在每个连接独立的 writer goroutine 里（`writer.go:185-208`）。
- 订阅恢复期间，广播走到 `SyncPublication` 也只是短暂获取 `PubSubSync.mu` 的 RLock 和该频道 buffer 的 mutex 做追加（`sync.go:145-200`）；慢的历史读取发生在 `ReadBuffered` 之外、不持有这些锁，所以**广播 goroutine 不会被某个连接的慢历史读取卡住**。
- gap repair 的历史读专门放在独立 goroutine，broker goroutine 在 repair 期间只排队（AGENTS.md 的 gap repair 不变量），同样不在锁里做 IO。

### 5.2 对同连接其他频道的影响

影响是**资源耦合**而非锁阻塞：

1. **写队列是每连接一条**（`c.messageWriter`，容量 `ClientQueueMaxSize`，默认 1MB）。一个频道的突发把队列撑爆后，`enqueue` 返回 `DisconnectSlow`（`writer.go:299-301`），**整条连接被断开**，该连接上所有频道一起受害，而不是只停掉慢的那一个。
2. **恢复缓冲的容量也是每连接共享、且与写队列分开计数**（`sync.go:29-31`，AGENTS.md：“All buffers of a client share one limit … however many channels it subscribes to”）。一个频道在恢复期间涌入大量发布，会耗尽共享的 `held` 预算，导致**另一个频道**的订阅在同步点因 `pubsOverflowed` 拿到 insufficient state 而重建。`TestClientRecoveryQueueLimitSharedBySubscriptions`（`client_test.go:7270-7343`）专门验证两个频道同时恢复时一个大发布即可触发 3010。
3. 反方向的保护也存在：缓冲与写队列是两个独立限额，缓冲里持有的数据不计入写队列，避免“恢复中的积压”和“待写网络帧”互相挤爆（`client_test.go:7292-7295` 的注释）。

### 5.3 对同时广播的其他客户端的影响

- **正常情况下没有影响**：各客户端有独立 writer 队列和独立 writer goroutine。一个慢客户端只会让自己的队列增长并最终吃到 `DisconnectSlow` 被摘除；广播循环对它的那次 `enqueue` 仍然是瞬时返回（失败时 `spawnCloseUnlessClosing` 异步关闭，`client.go:798-822`，注释明确“close in goroutine to not block message broadcast”）。
- **唯一的共享点是 hub shard 锁**：同一 shard（共 64 片，按频道名哈希）上的广播共享一把 RLock，而 `addSub`/`removeSub` 取写锁。广播循环内仍有每订阅者的编码、tags 过滤等 CPU 开销（`hub.go:1224-1420`），订阅者数量大会拉长持锁时间，进而阻塞同 shard 频道的订阅/退订操作和其他广播获取 RLock 的时机——但这是**订阅者规模与编码成本**问题，慢网络消费者本身不会拉长持锁时间，因为它的慢发生在锁外的 writer goroutine 里。
- 缓冲溢出的代价也只落在发起订阅的那个客户端上（重建它的订阅/断它的连接），不波及同频道其他客户端；其他客户端的广播仍走各自的入队路径。

---

## 6. 结论

1. **方案 A（先回复后进广播）不可用。** 历史读取结束到进入 hub 之间存在无保护窗口，PUB/SUB 丢失或延迟的发布既进不了历史也进不了实时流，两段流没有重叠就无法去重和检测缺口，消息会静默丢失、且最多延迟一个 position check 周期才被发现。任何补救本质上都要重新引入“进 hub 前先开缓冲”，即退回方案 B。
2. **方案 B（先进广播、确认后交接积压）是可用且已实现的顺序。** `StartBuffering → addSubscription → 读历史 → ReadBuffered/MergePublications → 写回复 → commit → StopBuffering` 保证历史读取期间到达的发布要么被收集合并、要么在同步点后排队并排在回复之后写出，配合 offset 去重与连续性校验，实现不重、不漏、不错序；无 offset 发布靠“同步点前丢弃、同步点后入队”保证不越位。
3. **记录无法衔接时不允许带缺口继续**：收集侧溢出/epoch 混杂/合并出现缺口 → 本次订阅失败并 `CancelBuffering`；交接侧队列溢出 → `StopBuffering` 报告后重建。客户端订阅按频道退订重订（code 2500），服务端订阅断开整条连接（code 3010），由对端带着最后已知位置重新恢复。
4. **慢订阅的影响边界由“广播不等待、队列每连接独立、缓冲限额每连接共享”三条机制决定**：慢消费者不会卡住广播 goroutine 或其他客户端，但会通过共享的写队列（`DisconnectSlow` 断全连接）和共享的恢复缓冲限额（一个频道的突发可使同连接另一频道订阅 insufficient state）牵连同连接的其他频道；对其他客户端的唯一间接影响是 hub shard 锁被大规模广播的 CPU 开销短暂占用，与网络慢无关。

### 关键代码索引

| 机制 | 位置 |
|---|---|
| 三阶段缓冲与不阻塞语义 | `internal/recovery/sync.go:10-37, 100-200, 237-311` |
| 合并去重与连续性校验 | `internal/recovery/helpers.go:39-104` |
| 客户端订阅完整顺序 | `client.go:5272-5303, 5494-5511, 5602, 5664-5687` |
| 广播侧缓冲入口 | `client.go:5998-6011, 6088-6098` |
| 运行期缺口/epoch/lag 判定 | `client.go:5909-5955` |
| insufficient state 处置 | `client.go:5819-5845`；`disconnect.go:93-99`；`unsubscribe.go:63-67` |
| map / 服务端订阅同一顺序 | `client_map.go:877-881, 984-1003, 1133-1163`；`client.go:4375-4383, 4662-4692` |
| 广播持锁与非阻塞入队 | `hub.go:1204-1421`；`writer.go:294-313`；`client.go:780-805` |
| 共享限额与溢出测试 | `config.go:160-163`；`client_test.go:7114-7343` |
| 节点侧缺口修复 | `channel_medium_gap_repair.go:68-106` |
