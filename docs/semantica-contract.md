# WhySignal × Semantica 0.6.5 持久化契约

## 结论

执行环境固定为 Python 3.12 和 `semantica==0.6.5`。七类证据硬契约均由真实
Semantica SQLite、ContextGraph、FAISS 和 PROV JSON-LD API 验证通过，测试没有
用 mock 替代 Semantica。业务层只接触 `EvidencePort` 的字符串 ID、UTC 时间、哈希、
类型和 JSON metadata。

## 实际调用的 API

- `semantica.provenance.manager.ProvenanceManager(storage_path=...)`
  - `track_entity()`：写入 Observation、DerivedFeature、AgentDecision。
  - `get_lineage()`：读取 SQLite 中的上游链。
  - `verify_chain()` 与 `check(strict=True)`：校验哈希链和悬空引用。
  - `export_prov(format="jsonld")`：生成真实 PROV-O JSON-LD。
- `semantica.context.context_graph.ContextGraph`
  - `add_node()`、`add_decision()`、`add_edge()`：记录决策上下文和 used 边。
  - `save_to_file()`、`load_from_file()`：保存和恢复 ContextGraph JSON。
- `semantica.vector_store.faiss_store.FAISSStore`
  - `create_index()`、`add_vectors()`、`save_index()`、`load_index()`：保存和恢复本地
    32 维决策指纹向量。
  - `get_vector()`、`get_metadata()`：重启后验证决策 ID、向量和 used refs。

Semantica 不是顶层聚合导出；上述类必须从各自子模块导入。

## 关系映射

| 领域语义 | Semantica 0.6.5 字段 | PROV-O 导出 |
| --- | --- | --- |
| 派生来源 | 仅 `parent_entity_id` 表示明确派生父项 | Entity `wasDerivedFrom` Entity |
| 实际使用 | `used_entities` | Activity `used` Entity |
| 生成活动 | `activity_id` | `wasGeneratedBy` |
| 归属主体 | `agent_id` | `wasAttributedTo` |

映射集中在 `SemanticaAdapter._map_provenance()`；业务代码不感知 Semantica 类型。
所有实体 ID 均由 kind 前缀和 `sha256(external_id)` 组成，跨进程、跨 SQLite 文件
可重复生成；相同 external ID 的完全相同重试直接返回已有引用，不产生版本副本。
领域模型在运行时只接受 `BTC-USDT-SWAP`。

`EvidenceLineage` 的 `used` 关系主体是 activity，而不是 AgentDecision entity；决策
entity 通过 `wasGeneratedBy` 指向该 activity。每个 Decision activity ID 都确定性地
绑定 decision entity ID 的 SHA-256 后缀，格式为
`whysignal:activity:agent-investigation:<decision-digest>`；因此依赖另一 Decision 的
lineage 不会把祖先活动的 used refs 聚合到根决策。0.6.5 的原始 JSON-LD 会把
`used_entities` 中非 `parent_entity_id` 的条目额外声明为 `wasDerivedFrom`。adapter
保留 `semantica_raw_prov_jsonld` 作为真实上游证据，同时在
`semantica_prov_jsonld` 中只移除这组多余的 plain/qualified derivation，保留原始
Activity `used`、`wasGeneratedBy` 和 `wasAttributedTo` 三元组。

## 核心契约结果

1. **Observation 重启读取：PASS。** 固定 `provenance.db` 写入后，新 adapter 可从
   SQLite 读取同一实体；独立数据库对同一 external ID 生成同一实体 ID。
2. **DerivedFeature wasDerivedFrom：PASS。** lineage 包含 Observation，关系名称为
   `wasDerivedFrom`。
3. **AgentDecision used refs：PASS。** 两条输入引用按原顺序完整保存在 provenance、
   ContextGraph 与 FAISS manifest。
4. **adapter 重启恢复：PASS。** 新 adapter 读取 lineage、ContextGraph JSON、FAISS
   index，并比对恢复向量及 used refs。
5. **篡改校验：PASS。** 测试用 SQLite 副本的 metadata 哈希被修改后，
   `verify_integrity()` 返回 `business_content_hash_mismatch`；ContextGraph 的 hash、
   instrument、outcome、reasoning、confidence、timestamp、used refs 任一字段在磁盘
   被改动，重启后也会返回对应 mismatch。category、decision_maker、scenario 以及
   provenance payload 中的全部业务 metadata 也纳入规范化比较；新增、删除或修改
   业务字段都会使完整性失败。
6. **JSON 导出：PASS。** 输出可由 `json.loads()` 读取，包含 `root_entity_id`、根限定
   lineage、完整性结果和 Semantica 生成的原始/规范化 PROV JSON-LD。测试用 RDF
   解析器逐项核对 `wasDerivedFrom`、Activity `used`、`wasGeneratedBy`、
   `wasAttributedTo` 的精确主体/客体 ID，并与新的 `ProvenanceManager` 直接读取的
   原始 lineage 交叉验证。
7. **Outcome / UserFeedback 重启读取：PASS。** Outcome 以 Candidate 与到期价格窗口为
   来源；UserFeedback 以 AgentDecision 为父实体。两者均保存真实业务 metadata，重启后
   可按稳定 ID 读取、校验并幂等重放。

最终命令：

```powershell
uv run pytest tests/contract -q
# 以 task-2-report.md 中最后一次执行结果为准
```

## 状态持久化和原子提交

每次 AgentDecision 写入后立即调用 `flush()`。adapter 先在 `agent_state/.stage-*`
写入 ContextGraph JSON、FAISS index 和 manifest，再将完整目录重命名为不可变
generation，最后用 `os.replace()` 原子替换 `CURRENT` 指针。启动只加载 `CURRENT`
指向且三件套完整的 generation，因此不会读取半写状态。Semantica 的 SQLite 实现
每次公共调用均关闭连接；契约测试退出后临时目录可直接回收，没有 adapter 后台线程。

由于 Semantica 的 SQLite 写入与本地 generation 不属于同一事务，adapter 会在调用
`track_entity()` 前原子写入 `decision-intents/intent-*.json` outbox。只有 CURRENT
替换成功后才删除 intent。若进程在 SQLite→generation 或 generation→CURRENT 之间
失败，合法幂等重试会先丢弃同进程脏内存、只加载 CURRENT 指向的已提交 generation，
再按完整 intent 重建 ContextGraph/FAISS 并重新 flush。故障注入测试覆盖重启重试和
同进程重试，且旧 CURRENT 在注入期间保持不变。

同一个 adapter 的全部 mutation、lineage/integrity 读取和 `flush()` 由一把可重入锁
串行化。在线编排对 `asyncio.to_thread` 的超时或取消不会取消底层同步线程：PG lease
会持续 heartbeat 到真实调用 settle，再记录 pending 或传播取消。永久阻塞因此会保守
阻塞当前 worker/shutdown，而不会释放 lease 后允许 takeover 与旧线程并发写本地状态。

Outcome 与 UserFeedback 使用 `post_decision_evidence_outbox` 执行 PostgreSQL-first
恢复：业务事实、不可变 payload 与 PENDING 状态先在一个 PG 事务中提交；Semantica
成功后才以 owner+epoch fencing 保存 `EvidenceRef` 并变更为 RECORDED。暂态失败不会
丢失 PG 事实，也不会让 API 虚称证据已经完成。

所有 `source_refs` / `used_refs` 在写新证据前均从真实 lineage 解析，并逐项比较 ID、
kind、UTC 时间和 content hash；随后执行完整性校验。字段伪造或来源自身被篡改都会在
进入 `track_entity()` 前被拒绝。

## 0.6.5 差异与兼容边界

- **FAISS ID/metadata 不持久化。** 实测 `save_index()` 后再 `load_index()`，底层向量
  数量仍为 1，但 `get_stats()["vector_count"] == 0` 且 `get_metadata(id) is None`。
  adapter 因此把有序 ID、metadata 和校验用向量写入同 generation 的 manifest；启动
  时先加载真实 FAISS index，再在 adapter 内补回 ID/metadata 并逐向量比对。这个兼容
  结构不经过 `EvidencePort` 暴露。
- **checksum 不覆盖 metadata。** 实测只改 SQLite `metadata.content_hash` 时，Semantica
  自身的 lineage checksum 和 hash chain 仍为有效。adapter 将业务 content hash 和
  canonical metadata hash 一并绑定到 Semantica 实际参与 checksum 的
  `source_document`，读取时重算后再给出完整性结论。
- **没有普通 JSON bundle API。** 0.6.5 提供 `export_prov("jsonld")`，没有根限定的
  普通 JSON 导出。adapter 输出稳定的 WhySignal JSON wrapper；
  `semantica_raw_prov_jsonld` 是 `export_prov("jsonld")` 的未修改结果，
  `semantica_prov_jsonld` 是上述 used/derivation 兼容层的规范化结果。两者仍是 SQLite
  存储级快照，而 wrapper 中的 lineage 是 root 限定。
- **`used_entities` 导出过度派生。** 0.6.5 的实现除 Activity `prov:used` 外，还会对
  每个非 parent used entity 生成 Entity `prov:wasDerivedFrom` 及 qualified derivation。
  0.6.5 没有公开的 entries 列举 API；adapter 因而把非公开
  `ProvenanceManager.storage.retrieve_all()` 明确收口为兼容层，结合上游
  `DEFAULT_BASE_URI` 定位并移除这些额外 triples。原始 JSON-LD 同时保留在 bundle，
  未伪称上游已经修复；升级 Semantica 时必须先重跑本契约。
- **上游时间警告。** `track_entity()` 内部仍使用 naive `datetime.utcnow()`，在
  Python 3.12 会发出弃用警告。WhySignal 的领域时间、metadata 和 Activity 时间均为
  UTC aware ISO 8601；上游生成时间保留 0.6.5 原样，未伪装为 aware datetime。
- **FAISS 向量不是语义嵌入。** Task 2 只以 content hash 生成可重复的 32 维持久化
  指纹，用于证明本地状态可恢复；不宣称具备语义相似度。真实语义嵌入属于后续 Agent
  调查能力，不能从本契约结果外推。
- **ContextGraph 重载会复制 content。** 0.6.5 的 `load_from_file()` 会把节点顶层
  `content` 再放入返回节点的 metadata。adapter 把这个副本视为上游内部字段，并把
  顶层 content 单独与 provenance `external_id` 比较；它不会被误算为业务 metadata。

以上差异均被收口到 adapter 并由契约测试锁定；没有失败项被写成“完整支持”。
