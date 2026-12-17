---
title: Framework Integrations
description: Embedded HawDB integrations for LlamaIndex, LangChain, RAGFlow, and Dify.
slug: /integrations
---

# Framework Integrations

The `integrations/` directory provides first-party integrations for popular AI agent and GraphRAG frameworks (installed or packaged from source):

| Framework | Package / Integration | What it provides | Source |
| --- | --- | --- | --- |
| **LlamaIndex** | `HawDBPropertyGraphStore` | Property graph store for entities, relations, and chunks. | [`integrations/llama-index-graph-stores-hawdb`](https://github.com/nowledge-co/hawdb/tree/main/integrations/llama-index-graph-stores-hawdb) |
| **LangChain** | `HawDBGraph` | `GraphStore` integration for `GraphDocument` and `GraphCypherQAChain`. | [`integrations/langchain-hawdb`](https://github.com/nowledge-co/hawdb/tree/main/integrations/langchain-hawdb) |
| **RAGFlow** | `ragflow-hawdb` | Embedded GraphRAG knowledge-graph store per dataset. | [`integrations/ragflow-hawdb`](https://github.com/nowledge-co/hawdb/tree/main/integrations/ragflow-hawdb) |
| **Dify** | `dify-plugin-hawdb` | Embedded SQL/Cypher tools and external knowledge retrieval plugin. | [`integrations/dify-plugin-hawdb`](https://github.com/nowledge-co/hawdb/tree/main/integrations/dify-plugin-hawdb) |
