# WhySignal × Semantica 0.6.5 持久化契约

## 结论

执行环境固定为 Python 3.12 和 `semantica==0.6.5`。六项硬契约均由真实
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
| 派生来源 | `parent_entity_id`，其他来源也放入 `used_entities` | `wasDerivedFrom` |
| 实际使用 | `used_entities` | Activity `used` Entity |
| 生成活动 | `activity_id` | `wasGeneratedBy` |
| 归属主体 | `agent_id` | `wasAttributedTo` |

映射集中在 `SemanticaAdapter._map_provenance()`；业务代码不感知 Semantica 类型。
三类实体 ID 均由 kind 前缀和 `sha256(external_id)` 组成，跨进程、跨 SQLite 文件
可重复生成；相同 external ID 的完全相同重试直接返回已有引用，不产生版本副本。
领域模型在运行时只接受 `BTC-USDT-SWAP`。

## 六项契约结果

1. **Observation 重启读取：PASS。** 固定 `provenance.db` 写入后，新 adapter 可从
   SQLite 读取同一实体；独立数据库对同一 external ID 生成同一实体 ID。
2. **DerivedFeature wasDerivedFrom：PASS。** lineage 包含 Observation，关系名称为
   `wasDerivedFrom`。
3. **AgentDecision used refs：PASS。** 两条输入引用按原顺序完整保存在 provenance、
   ContextGraph 与 FAISS manifest。
4. **adapter 重启恢复：PASS。** 新 adapter 读取 lineage、ContextGraph JSON、FAISS
   index，并比对恢复向量及 used refs。
5. **篡改校验：PASS。** 测试用 SQLite 副本的 metadata 哈希被修改后，
   `verify_integrity()` 返回 `business_content_hash_mismatch`。
6. **JSON 导出：PASS。** 输出可由 `json.loads()` 读取，包含 `root_entity_id`、根限定
   lineage、完整性结果和 Semantica 生成的 PROV JSON-LD。

最终命令：

```powershell
uv run pytest tests/contract -q
# 6 passed；同时出现 36 条 Semantica datetime.utcnow() 弃用警告
```

## 状态持久化和原子提交

每次 AgentDecision 写入后立即调用 `flush()`。adapter 先在 `agent_state/.stage-*`
写入 ContextGraph JSON、FAISS index 和 manifest，再将完整目录重命名为不可变
generation，最后用 `os.replace()` 原子替换 `CURRENT` 指针。启动只加载 `CURRENT`
指向且三件套完整的 generation，因此不会读取半写状态。Semantica 的 SQLite 实现
每次公共调用均关闭连接；契约测试退出后临时目录可直接回收，没有 adapter 后台线程。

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
  普通 JSON 导出。adapter 输出稳定的 WhySignal JSON wrapper，并嵌入 Semantica
  生成的 JSON-LD；当前 JSON-LD 是 SQLite 存储级快照，而 wrapper 中的 lineage 是
  root 限定。
- **上游时间警告。** `track_entity()` 内部仍使用 naive `datetime.utcnow()`，在
  Python 3.12 会发出弃用警告。WhySignal 的领域时间、metadata 和 Activity 时间均为
  UTC aware ISO 8601；上游生成时间保留 0.6.5 原样，未伪装为 aware datetime。
- **FAISS 向量不是语义嵌入。** Task 2 只以 content hash 生成可重复的 32 维持久化
  指纹，用于证明本地状态可恢复；不宣称具备语义相似度。真实语义嵌入属于后续 Agent
  调查能力，不能从本契约结果外推。

以上差异均被收口到 adapter 并由契约测试锁定；没有失败项被写成“完整支持”。
