### **The Layer Stack**

**Layer 0 — Project / Workspace** The top-level container. One project may contain multiple codebases (monorepo, microservices, frontend+backend pair). Stores: project name, purpose, list of constituent codebases with one-line summaries, cross-codebase relationships (which service calls which), tech stack overview, top-level architectural decisions.

**Layer 1 — Codebase / Repository** A single deployable or publishable unit. Stores: language(s), framework(s), entry points, build/run commands, directory map with summaries, external dependencies (package.json/requirements.txt digest), public API surface if it's a library.

**Layer 2 — Module / Package** A coherent subdirectory representing one logical concern (e.g., `auth/`, `payments/`, `models/`). Stores: purpose, exported symbols, internal vs. external consumers, key files with summaries, dependencies on other modules.

**Layer 3 — File** A single source file. Stores: file purpose, list of top-level symbols (classes, functions, constants), imports, exports, file-level docstring/header.

**Layer 4 — Symbol (Class / Top-level Function / Constant Group)** Stores: signature, docstring, responsibility, callers, callees, side effects, complexity notes. For classes, this layer summarizes the class itself; methods become Layer 5\.

**Layer 5 — Member / Sub-symbol (Method, nested function, significant block)** Stores: signature, body summary, parameters, return, exceptions raised, dependencies (what it calls), tests covering it.

**Layer 6 (optional) — Code chunk / Statement group** Only meaningful for very long functions you can't or won't refactor. A function broken into labeled blocks ("input validation," "main computation," "result formatting").

Most projects don't need Layer 6\. Many small projects collapse Layer 2 into Layer 1\.

### **What every node should carry (uniform schema)**

Regardless of layer, each node should have a consistent shape so tooling stays simple:

* **id** — stable identifier, ideally path-based (`project/codebase/module/file::ClassName.method_name`)  
* **layer** — 0 through 6  
* **name** — human-readable  
* **summary\_short** — one sentence (used when this node appears as a child in its parent's view)  
* **summary\_long** — paragraph (used when this node is the focus)  
* **parent\_id** and **children\_ids**  
* **dependencies** — outbound references to other node ids (imports, calls, inherits-from)  
* **dependents** — inbound references (computed, not authored)  
* **source\_location** — file path \+ line range (null for Layer 0/1)  
* **content\_hash** — hash of the underlying source so you know when to re-index  
* **metadata** — layer-specific fields (language, framework, complexity, test coverage, etc.)

The dependencies/dependents pair is what turns this from a tree into a *graph layered on top of a tree*, which is what you actually need — code relationships are not hierarchical even when code organization is.

### **A few design principles worth committing to**

**Summaries cascade upward, details cascade downward.** A parent's summary is generated from its children's short summaries plus its own metadata, not written independently. This keeps the hierarchy coherent — when a leaf changes, the change propagates up through re-summarization.

**Each node should be independently useful.** Someone (or an LLM) reading just one node's `summary_long` plus its dependencies should understand what it does without needing to read children. This is the hardest part to get right, and it's what distinguishes a good hierarchical index from a glorified directory listing.

**Granularity should be adaptive, not rigid.** A 10-line utility file doesn't need Layer 4 and 5 — its file-level summary covers everything. A 2000-line god-class needs every layer down to 6\. Let the indexer decide based on size/complexity thresholds rather than indexing every node at every layer.

**Re-indexing should be incremental.** Hash content at every layer; only regenerate summaries for nodes whose content\_hash (or whose children's hashes) changed. Without this, the index becomes too   
expensive to keep fresh on a real codebase.

A coordinator distributes hierarchically-ordered work units across a pool of stateless workers, each bound to an independent quota source, with shared state living in a queue \+ database that any worker can read and any worker can resume from.

### **The components**

**1\. The Job Planner (runs once at start)**

Walks the filesystem, builds the *skeleton* of the hierarchy — the parent/child tree from Layer 0 down to Layer 5 — without doing any LLM work yet. Output is a list of nodes, each with an ID, layer, parent, file path, and content hash. This is pure parsing (tree-sitter, AST walks) and takes minutes, not hours, even on huge codebases.

The planner also computes a **dependency DAG between layers**: Layer 5 has no LLM dependencies, Layer 4 depends on its Layer 5 children being done, Layer 3 on Layer 4, etc. Within a layer, all nodes are independent.

**2\. The Work Queue**

A persistent queue (Redis Streams, RabbitMQ, SQS, or even a Postgres table with `SELECT FOR UPDATE SKIP LOCKED` if you want simplicity) holding pending work units. Each unit is just `{node_id, layer, retry_count}`. The queue must support:

* Atomic claim-and-lock so two workers never grab the same unit  
* Visibility timeout (if a worker dies mid-task, the unit reappears for someone else)  
* Per-layer queues or priorities (so you can drain Layer 5 fully before Layer 4 starts dispatching)

Don't overthink this — for a one-shot indexing job, a Postgres table works fine and is easier to debug than dedicated queue systems.

**3\. The State Store**

A database (Postgres, SQLite for small jobs) holding the actual index nodes — the schema from the original design. Workers read child summaries from here when working on a parent, and write their results here when done. Two columns matter most: `status` (pending/in\_progress/done/failed) and `content_hash`. The hash is what enables incremental re-indexing later.

**4\. The Workers (the parallel part)**

Each worker is a stateless process running in a loop:

while True:  
    unit \= queue.claim\_next(visibility\_timeout=300s)  
    if unit is None: sleep\_and\_retry()  
      
    node \= state\_store.get(unit.node\_id)  
    children \= state\_store.get\_children\_summaries(node.id)  
    source \= read\_source(node.file\_path, node.line\_range)  
      
    summary \= llm.summarize(prompt(node, children, source))  
      
    state\_store.update(node.id, summary, status='done')  
    queue.ack(unit)  
      
    \# If this completes a parent's children, enqueue the parent  
    parent \= node.parent\_id  
    if state\_store.all\_children\_done(parent):  
        queue.enqueue(parent)

That's the entire worker. The intelligence is in the orchestration around it, not in the worker itself.

**5\. The Quota Router**

This is the piece most designs get wrong. Each worker is bound at startup to a specific *credential pool* — a (provider, project, API key) tuple — and only uses that pool. So if you have 5 GCP projects, you run 5 worker pools, each with its own credentials. Within a pool you can have many worker processes (limited by the pool's TPM, typically 50–200 concurrent calls saturates 1M TPM).

The router's job is to ensure work is distributed *roughly evenly* across pools — usually just round-robin assignment as units enter the queue, or letting workers pull from a single shared queue is fine since faster pools naturally consume more.

Critically, **the router handles 429 rate-limit errors at the pool level**: if pool A is throttled, its workers back off, and pool B's workers keep going. They're not sharing fate.

**6\. The Coordinator**

A single process (can be your laptop) that monitors progress, handles layer transitions, and decides when to stop. Its responsibilities:

* Watch when Layer N is fully `done`, then enqueue Layer N-1's eligible nodes  
* Surface metrics: tokens/min per pool, % complete per layer, error rates  
* Handle the "this node failed 3 times" case — log it, mark it skipped, alert  
* Trigger the final cascade summarization once leaves are complete

### **How parallelism actually scales here**

With this design, your throughput is:

total\_throughput \= sum(pool\_throughput for pool in pools)

Each pool's throughput is bounded by its TPM. Workers within a pool just need to be numerous enough to saturate it — usually 50–100 concurrent async calls per pool does it. So if you have 5 GCP projects at 1M TPM each \+ Anthropic at 400K TPM \+ OpenAI at 500K TPM, you've got \~5.9M effective TPM, and the VS Code job that took 75 minutes on one pool now takes \~13 minutes on aggregate compute time.

The end-to-end wall clock will be slightly longer because of layer dependencies — Layer 5 must finish before Layer 4 fully drains — but since Layer 5 is 90% of the volume, the impact is small. Realistically: **15–25 minutes for VS Code with this setup**.

### **Layer dependencies and the "stragglers" problem**

The naïve version of this design has a problem: each layer is a barrier. You finish Layer 5, *then* start Layer 4\. If 99% of Layer 5 finishes in 12 minutes but a few stragglers take 18 minutes, the whole pipeline waits.

The fix is **streaming layer transitions**: as soon as *all children of a specific parent* are done, enqueue that parent immediately, even if other Layer 5 work is still running. So Layer 4 starts dispatching while Layer 5 is still draining, and you stay close to fully saturated throughout.

The worker pseudocode I wrote above already does this — the `if all_children_done(parent): enqueue(parent)` check is what enables it. This is the single most important optimization in the system.

### **Failure modes and what to do about them**

A few things will go wrong, and the design should handle them without restarting from scratch:

*Worker crashes mid-task* — the queue's visibility timeout reclaims the unit after N minutes, another worker picks it up. Idempotency comes from the state store: if a worker checks `status` before starting and finds it's already `done`, it skips.

*Quota exhaustion on one pool* — that pool's workers sleep with exponential backoff. Other pools continue. The coordinator surfaces "Pool X has been throttled for 5 minutes" so you can decide whether to add capacity.

*Bad LLM response (malformed JSON, refusal, hallucinated structure)* — workers retry up to N times, then mark the node as `failed` with the error. The coordinator decides whether to fail the job or proceed with gaps. For indexing, proceeding with gaps is almost always the right call.

*Source file too large for context* — the planner should detect this upfront and split into Layer 6 chunks, or you handle it dynamically in the worker by chunking and doing a meta-summary.

*Re-running on partial failure* — the state store's `status` column means restarting the job just resumes from where it left off. Don't ever design this to require a clean run.

### **What this looks like in practice**

Concretely, you'd have:

* A Postgres database with two tables (`nodes` and `work_queue`)  
* A Python script that walks the codebase and populates them (the planner)  
* A worker script you run N times with different `--credentials` flags, each pointing at a different pool  
* A small dashboard (or just `SELECT count(*) GROUP BY status, layer`) for monitoring  
* A coordinator script that watches for layer completion and triggers cascade

Total: maybe 800–1500 lines of Python. Not a small project, but not a huge one either.

### **The honest tradeoffs**

This design optimizes for *throughput on a one-shot full index*. For incremental re-indexing (after the initial pass), you don't need most of this machinery — you just compute the diff of changed `content_hash`es and run a small batch. So if your goal is "index VS Code once, then keep it fresh," you build this once, pay the cost of full indexing, then operate on a much simpler incremental pipeline 99% of the time.

The other thing this design *deliberately doesn't include* is autonomous "sub-agents that decide what to index." The workers here are dumb — they just execute one specific summarization task each. That's a feature, not a bug: at this scale, smart agents with planning capability are unnecessary overhead. Save agentic reasoning for the *query* side of the system, where it actually adds value.

Want me to go a level deeper on any specific piece — the planner's tree-sitter integration, the prompt design for cascading summaries, the schema for the `nodes` table, or how to handle the dependency-graph extraction (which I've been treating as a separate concern from summarization but actually has its own parallelization story)?

**Memory Operations System for Coding Agents**

Alright, this is a meaty design problem. Let me work through it carefully because the architecture choice here cascades into everything else.

### **First, the core architectural question**

You proposed: *client agent → your agent/LLM → your DB → results back*. Let me push back on this before we design around it, because I think it's the wrong default.

**The proxy-agent model has three problems:**

1. **Latency tax.** Every memory operation now costs \~2-5s of LLM inference on your side. A coding agent doing 20 lookups per task adds 40-100s of pure overhead.  
2. **Token cost duplication.** The client agent already paid tokens to formulate the request; now you pay tokens to interpret it; then more tokens to formulate the response.  
3. **Translation loss.** Your LLM has to guess what the client agent wanted. This is where laser-accuracy dies.

**The better default: expose a structured tool API, not a conversational agent.** The client agent calls `memory.get_node(id)` or `memory.search("auth flow")` directly via tool calls — same way it calls `read_file` or `grep`. Your LLM only enters the picture for operations that genuinely need reasoning (like *writing* good summaries during indexing/updates).

Hybrid model — and this is what I'd actually build:

| Operation type | Who handles it |
| ----- | ----- |
| Reads (get, search, traverse) | Direct API, no LLM |
| Writes from raw code (re-index after file change) | Your LLM (cascading summarization) |
| Writes from agent observations ("this function actually does X") | Direct API, agent-authored |
| Conflict resolution / merging memories | Your LLM |

This keeps the hot path (reads) zero-latency and reserves your LLM for where it earns its cost (generating good summaries).

---

### **The operation surface**

Let me lay out what a coding agent actually needs. I'll group by access pattern because that's what determines indexing strategy.

#### **Read operations (95% of traffic, must be sub-100ms)**

**`get_node(id)`** — fetch a single node by path-based ID. Returns summary\_long, dependencies, dependents, source\_location. The bread and butter.

**`get_node_with_context(id, depth=1)`** — fetch a node plus its immediate parent's summary and immediate children's short summaries. This is what an agent usually wants: "tell me about `AuthService.login` and give me enough context to understand it." Single query, denormalized response.

**`search(query, layer_filter=None, top_k=10)`** — semantic search across summaries. Returns ranked node IDs \+ short summaries. This is the entry point for most agent tasks.

**`search_by_symbol(name, fuzzy=True)`** — exact/fuzzy symbol name lookup. Critical because agents often know the name but not the path. `search_by_symbol("login")` should find `AuthService.login`, `LoginController`, `login_user`, etc.

**`get_dependencies(id, direction='out', transitive=False, max_depth=3)`** — graph traversal. "What does this function call?" or with `direction='in'`, "what calls this function?" Transitive lets you do impact analysis.

**`get_path(from_id, to_id)`** — shortest dependency path between two nodes. Useful for "how does the API request eventually hit the database?"

**`list_children(id, layer=None)`** — directory-style listing. Cheap, just an indexed lookup on parent\_id.

**`get_subtree_summary(id, max_tokens=2000)`** — give the agent a token-budgeted view of an entire module. Walks down, includes summaries until budget is hit, prioritizes breadth then depth. This is the "show me everything about auth/" operation.

#### **Write operations (rare, can be slower)**

**`upsert_node(node)`** — create or update. Agent-authored writes go here. Triggers re-summarization of the parent (queued, not synchronous).

**`annotate(id, annotation, author='agent'|'user')`** — append a note without rewriting the summary. Critical for agent-discovered facts: "this function has a subtle race condition," "this is called from a cron job not visible in static analysis." Annotations are a separate field, not merged into summary\_long, so they don't get overwritten by re-indexing.

**`invalidate(id, reason)`** — mark a node as stale. Triggers re-indexing on next access or next batch run. Use when you know something changed but don't have the new content yet.

**`delete_node(id, cascade=True)`** — remove a node. Cascade deletes children. Soft-delete by default (set `deleted_at`), hard-delete only on explicit cleanup.

**`merge_nodes(ids, strategy='llm'|'concat')`** — when two nodes describe the same thing (e.g., after a refactor merged two files). This one genuinely needs your LLM.

**`reindex(scope_id, force=False)`** — trigger a re-index of a subtree. Respects content\_hash unless force=True.

#### **Bulk operations (for indexing pipeline integration)**

**`batch_get(ids[])`** — single roundtrip for multiple nodes. Always use this over a loop.

**`batch_search(queries[])`** — batched semantic search.

**`diff_since(timestamp)`** — what changed in the index since X. Useful for the agent to know if its cached understanding is stale.

---

### **The schema, refined for these operations**

Building on the original uniform schema, here's what I'd actually put in the database:

nodes  
  id              TEXT PRIMARY KEY  \-- path-based, e.g. "vscode/extensions/auth/src/login.ts::AuthService.login"  
  layer           SMALLINT  
  name            TEXT  
  parent\_id       TEXT REFERENCES nodes(id)  
  summary\_short   TEXT              \-- 1 sentence, \~30 tokens  
  summary\_long    TEXT              \-- paragraph, \~200 tokens  
  source\_path     TEXT  
  source\_range    INT4RANGE         \-- \[start\_line, end\_line)  
  content\_hash    TEXT              \-- hash of underlying source  
  summary\_hash    TEXT              \-- hash of summary\_long for change detection  
  embedding       VECTOR(1024)      \-- on summary\_long  
  metadata        JSONB             \-- layer-specific  
  status          TEXT              \-- 'fresh' | 'stale' | 'indexing' | 'failed'  
  created\_at      TIMESTAMPTZ  
  updated\_at      TIMESTAMPTZ  
  deleted\_at      TIMESTAMPTZ       \-- soft delete

annotations  
  id              UUID PRIMARY KEY  
  node\_id         TEXT REFERENCES nodes(id)  
  content         TEXT  
  author          TEXT              \-- 'agent:claude-sonnet-4', 'user:alice', 'system'  
  created\_at      TIMESTAMPTZ  
  \-- never updated, only appended; supersedes via created\_at ordering

edges  
  from\_id         TEXT REFERENCES nodes(id)  
  to\_id           TEXT REFERENCES nodes(id)  
  kind            TEXT              \-- 'imports' | 'calls' | 'inherits' | 'references'  
  PRIMARY KEY (from\_id, to\_id, kind)

  INDEX edges\_to\_idx ON (to\_id, kind)  \-- for reverse lookup (dependents)

The reason annotations are separate: when you re-index a file, the agent's hard-won discoveries shouldn't be lost. The summary regenerates from source; annotations persist independently and are surfaced alongside.

The reason `summary_hash` is separate from `content_hash`: a child's summary changing should propagate to parent re-summarization, even if the child's source didn't change (because re-summarization with better prompts or after merge can produce different output).

---

### **Indexes that earn their cost**

CREATE INDEX nodes\_parent ON nodes(parent\_id) WHERE deleted\_at IS NULL;  
CREATE INDEX nodes\_layer ON nodes(layer);  
CREATE INDEX nodes\_name\_trgm ON nodes USING gin(name gin\_trgm\_ops);  \-- fuzzy symbol search  
CREATE INDEX nodes\_embedding ON nodes USING hnsw(embedding vector\_cosine\_ops);  
CREATE INDEX nodes\_status ON nodes(status) WHERE status \!= 'fresh';  \-- partial index, tiny  
CREATE INDEX nodes\_path ON nodes(source\_path);

The `status != 'fresh'` partial index is the move that makes "find all stale nodes" fast without bloating storage — 99% of nodes are fresh, so the index only contains the interesting 1%.

Postgres \+ pgvector handles all of this in one system. Don't split the vector store into a separate service unless you're past 50M nodes — the operational cost isn't worth it before then.

---

### **The hot read path: how to actually make this fast**

For a coding agent, the dominant pattern is:

1. Search for relevant nodes (1 vector query)  
2. Pull the top 5-10 with full context (1 batch query)  
3. Maybe traverse dependencies (1-2 graph queries)

Total: \~4 queries per agent task, ideally under 200ms aggregate. To hit that:

**Cache aggressively at the app layer.** Node summaries change rarely (only on re-index). A simple LRU cache keyed by `(node_id, summary_hash)` with a 5-minute TTL eliminates 80%+ of DB reads in a typical session.

**Denormalize for `get_node_with_context`.** Either compute a `parent_summary_short` and `children_summaries` cached column, or use a materialized view refreshed when summaries change. The single-query version is 10-20x faster than three separate queries.

**Use hybrid search, not pure vector.** Vector search alone misses exact symbol matches; trigram alone misses semantic intent. Run both, merge with reciprocal rank fusion. It's 30 lines of code and meaningfully better than either alone.

**Pre-compute a "neighborhood" embedding for each node.** Concatenate the node's summary with its parent's and direct dependencies' summaries before embedding. Search recall improves significantly because context disambiguates ("login" alone is ambiguous; "login in auth module that calls JWT verifier" is not).

---

### **Write path: when LLM enters**

For agent-authored writes (annotations, observations), no LLM. The agent already wrote good text; just store it.

For code-change writes (re-index after a file changes), this is where the worker pool from your original design plugs in:

1. File change detected (filesystem watcher, git hook, or explicit `invalidate` call)  
2. Compute new `content_hash`, mark node as `stale`  
3. Worker picks up stale nodes from queue, regenerates summary using the cascading prompt (children's short summaries \+ own source)  
4. Update `summary_hash`; if it changed, mark parent stale (cascade)  
5. Re-embed, update vector index

The cascade-on-summary-change is critical and easy to get wrong. If you cascade on every summary regeneration, a single file change can invalidate the whole tree. Only cascade when `summary_hash` actually changes — same content, same summary, no propagation.

---

### **Should your LLM be in the loop at all?**

Going back to your original question: **yes, but only for two things.**

**1\. Indexing/re-indexing.** Generating summaries, merging conflicting nodes, deciding when a node should be split into Layer 6 chunks. This is where your LLM adds real value because the output (a good summary) is reused thousands of times.

**2\. Optional query rewriting for high-stakes searches.** When the client agent's search query is vague ("find the auth stuff"), an LLM pre-processor can expand it into multiple targeted searches. But this should be opt-in via a `search(query, rewrite=True)` flag, not the default — because most queries are precise enough already.

**Don't put your LLM in the read path by default.** The client agent is already an LLM; adding another LLM hop is just expensive translation. Expose a clean tool API and let the client agent reason directly over your data.

---

 

**Git-Synced Memory Operations**

This is a really interesting design problem because you're essentially building a *parallel version control system that shadows git's*. Let me think through this carefully — there are some non-obvious traps here.

### **The core architectural choice (this one matters a lot)**

You have three real options for how memories relate to git, and picking the wrong one will haunt you forever:

**Option A: Memories live IN the repo** (as files in `.memory/` or similar) Git tracks them natively. Branching, merging, sharing all "just work" because git does it.

**Option B: Memories live OUTSIDE the repo, keyed by git refs** Your DB stores memories indexed by `(repo_id, commit_sha)`. You watch git events and snapshot accordingly.

**Option C: Hybrid — pointers in repo, content in DB** A small manifest file in the repo (`.memory/manifest.json`) lists memory node IDs and their content hashes. Actual summary content lives in your DB. Git versions the manifest; the DB versions the content.

Let me argue for **Option C**, because A and B both have fatal problems:

Option A puts megabytes of LLM-generated summaries into git history. Cloning becomes painful, diffs become noise, and you can't share memories selectively (the team member who wants memories has to want the bloat too). Also: every re-summarization is a git commit, which pollutes history horribly.

Option B sounds clean but breaks down on branching. When a user creates a branch, do you copy all memories? (Storage explosion.) Reference them? (Now branch deletion orphans memory.) And sharing means exporting from your DB — you've reinvented git outside of git.

Option C is what works. The repo contains a tiny manifest (kilobytes, diffable, mergeable) that says "at this commit, these are the canonical memory nodes and their content hashes." The actual content is in your DB, content-addressed. Git handles versioning, branching, sharing, conflict markers — all for free. Your DB just needs to be a content-addressed store that resolves hashes to summaries.

This is essentially how git itself works internally (objects \+ refs), and how Git LFS works for large files. You're applying the same pattern to memories.

### **The manifest file design**

.memory/  
├── manifest.json          \# versioned, committed  
├── config.json            \# repo-level config (committed)  
└── .gitignore             \# ignores local cache

The manifest looks like:

json  
{  
  "version": "1",  
  "indexed\_commit": "a3f5c2e...",  
  "generated\_at": "2026-05-02T10:30:00Z",  
  "nodes": {  
    "src/auth/login.ts::AuthService.login": {  
      "layer": 5,  
      "content\_hash": "sha256:9b1c...",  
      "summary\_hash": "sha256:4d2a...",  
      "source\_range": \[42, 78\]  
    },  
    "src/auth/login.ts::AuthService": {  
      "layer": 4,  
      "content\_hash": "sha256:2e8f...",  
      "summary\_hash": "sha256:7a1b...",  
      "source\_range": \[20, 200\]  
    }  
    // ...  
  },  
  "annotations": {  
    "src/auth/login.ts::AuthService.login": \[  
      {"hash": "sha256:c3d4...", "author": "agent:claude", "created\_at": "..."}  
    \]  
  }  
}

A few critical design choices baked in here:

**`summary_hash` is what git tracks, not the summary itself.** When the summary changes, the hash changes, the manifest line changes, git sees a one-line diff. The actual summary text is fetched from your DB by hash. This keeps the diffable surface tiny.

**Annotations are listed by hash too.** Same content-addressing applies. An agent's discovery becomes a hash entry in the manifest; the text lives in your DB.

**`indexed_commit` records what source the manifest was generated against.** If `git HEAD` doesn't match `indexed_commit`, the manifest is stale and you know what diff to apply.

The manifest should be ordered deterministically (sorted keys) so git diffs are minimal and merges are clean. JSON with sorted keys works; some people prefer a custom format that's even more diff-friendly, but JSON is fine.

### **How detection actually works**

You said the user doesn't perform memory operations directly — git operations should be detected. Here's how to do that without being fragile:

**Layer 1: Git hooks installed by your CLI** (`memory init` sets these up)

* `post-commit`: regenerate manifest if source changed, commit it as part of the same commit (amend) or as a follow-up  
* `post-checkout`: load the manifest from the new ref, sync local DB cache  
* `post-merge`: handle manifest merge resolution (more on this below)  
* `post-rewrite`: handle rebase/amend by re-syncing  
* `pre-push`: ensure manifest content is uploaded to your DB before pushing the ref

**Layer 2: A filesystem watcher** that catches `.git/HEAD`, `.git/refs/`, `.git/index` changes This is your safety net for when hooks don't fire (other git clients, IDE git integrations, manual operations). Watching `.git/HEAD` tells you about checkouts; watching `.git/refs/heads/` tells you about branch operations.

**Layer 3: Periodic reconciliation** A daemon process that every N minutes compares the current `git rev-parse HEAD` to the last known state and catches up if anything was missed.

You need all three layers because each has failure modes the others cover. Hooks are most accurate but can be bypassed. Watchers catch bypass cases but miss semantic context (you see HEAD changed but not whether it was a commit, checkout, or rebase). Reconciliation is slow but catches everything eventually.

The CLI `memory init` should also handle the awkward problem that git hooks don't compose well — if the user already has a `post-commit` hook, you need to chain rather than replace. Use `pre-commit` framework conventions or write a small dispatcher.

### **The operations, mapped to git events**

Let me walk through each git operation and what your system does:

**`git commit`** → post-commit hook fires → diff source files between HEAD\~1 and HEAD → identify changed nodes → mark them stale in local DB → regenerate summaries (async, non-blocking — the commit completes immediately) → update manifest → either amend the commit or create a follow-up `[memory] update manifest` commit. I'd recommend follow-up commits with a configurable squash setting, because amending breaks signed commits and confuses people.

**`git checkout <branch>`** → post-checkout hook fires → read `.memory/manifest.json` from the new ref → diff against current local DB cache → fetch any missing summary content from your DB by hash → update local working set. Fast because content is cached by hash, so switching branches that share most code is nearly instant.

**`git push`** → pre-push hook fires → ensure all summary/annotation hashes referenced in pushed manifests exist in your DB (upload any local-only ones) → allow push to proceed. This is the moment memories become shareable; until push, they're local.

**`git pull` / `git fetch`** → post-merge or post-rewrite hook fires → new manifest arrives via git → resolve any merge conflicts in manifest → fetch referenced summaries from your DB → local cache is now in sync.

**`git branch <new>`** → no hook needed; the manifest is already in the tree, branches just reference the same manifest until divergence.

**`git revert <commit>`** → produces a new commit with reverted source AND reverted manifest entries, all handled by normal git revert. Memories revert "for free" because they're in the tree.

**`git reset --hard <commit>`** → post-checkout fires → manifest at that commit is restored → local DB cache resyncs to that state.

**`git stash`** → manifest changes get stashed along with source changes, no special handling needed.

### **The hard part: merge conflicts in manifests**

This is where the design gets tested. When two branches both modified memory for the same node, you get a manifest merge conflict. Standard git merge will produce conflict markers in the JSON, which is ugly but workable.

You have three strategies, and you should support all three with config:

**Strategy 1: Always take newest** (timestamp-based auto-resolve) Useful for personal projects. Configured via `.memory/config.json: { "merge_strategy": "newest" }`. A custom git merge driver registered in `.gitattributes` handles this:

.memory/manifest.json merge=memory-manifest

And `memory-manifest` is a merge driver registered in `.git/config` that runs your CLI to do semantic merging instead of textual merging.

**Strategy 2: LLM-resolve** (your LLM merges the two summaries) When both branches have meaningful but different summaries for the same node, your LLM reads both plus the current source and produces a merged summary. This is one of the legitimate places your LLM earns its cost — semantic merging is genuinely hard to do otherwise.

**Strategy 3: Manual** (surface the conflict to the user) Your CLI provides `memory resolve` which shows the conflict in a structured way:

Conflict at src/auth/login.ts::AuthService.login

\[ours\]   "Validates credentials and returns a JWT, with rate limiting"  
\[theirs\] "Authenticates user against the database, supports OAuth"

Annotations:  
\[ours\]   \- "rate limit is 5/min" (alice, 2d ago)  
\[theirs\] \- "OAuth flow added" (bob, 1d ago)

Choose: \[o\]urs, \[t\]heirs, \[m\]erge with LLM, \[e\]dit manually

For annotations specifically, the default should be **union** — both branches' annotations are kept, since they're append-only observations and conflict-resolution by deletion would lose information. Only the summary itself needs real resolution.

### **Sharing across users — what actually happens**

A teammate clones a repo with memories. The flow:

1. `git clone` brings down `.memory/manifest.json` along with source  
2. First time they run an operation that needs memory, your CLI detects manifest exists but local DB cache is empty  
3. CLI authenticates against your service, requests summary content for all hashes in the manifest  
4. Your DB serves them (these are content-addressed, so you can serve them to anyone who has the manifest — which means they have access to the repo, which is your authorization signal)  
5. Local DB populated, agent ready to use memories

This means **anyone who can clone the repo can read the memories**, which is the right default — git permissions are the source of truth for access.

For private/personal annotations, support a separate `.memory/private/` directory that's gitignored. These don't sync via git but can sync via your service if the user wants cross-device access.

### **Storage and deduplication**

Because everything is content-addressed by hash, your DB naturally deduplicates. If 50 users index the React codebase, the summary for `useState` is stored once. This is huge for cost.

content\_store  
  hash            TEXT PRIMARY KEY      \-- sha256  
  content         TEXT  
  content\_type    TEXT                  \-- 'summary' | 'annotation' | 'embedding'  
  ref\_count       INT                   \-- for GC  
  created\_at      TIMESTAMPTZ

manifest\_refs  
  repo\_id         TEXT  
  commit\_sha      TEXT  
  node\_id         TEXT  
  content\_hash    TEXT REFERENCES content\_store(hash)  
  PRIMARY KEY (repo\_id, commit\_sha, node\_id)

When a manifest references a hash, increment ref\_count. When all manifests stop referencing it (through history pruning or repo deletion), decrement and eventually GC. Standard content-addressed storage pattern.

### **The "indexed\_commit drift" problem**

Here's a subtle issue: between when the indexer ran and when the user committed, source can drift. The manifest's `indexed_commit` might lag behind HEAD by several commits.

Three states are possible at any moment:

* **Synced**: `indexed_commit == HEAD`, manifest perfectly matches source  
* **Drifting**: `indexed_commit` is an ancestor of HEAD, some files have changed since  
* **Diverged**: `indexed_commit` and HEAD share an ancestor but neither contains the other (rare, happens after rebases)

Your read operations need to handle drifting gracefully. When an agent asks for memory about a file that has changed since indexing, the response should include a `staleness` indicator:

json  
{  
  "node\_id": "src/auth/login.ts::AuthService.login",  
  "summary": "...",  
  "staleness": {  
    "indexed\_at\_commit": "a3f5c2e",  
    "current\_commit": "b8d1a4f",  
    "source\_changed": true,  
    "lines\_changed": 12  
  }  
}

The agent can then decide: trust the summary, or re-read the source, or trigger a re-index. This is much better than silently serving stale data or refusing to serve until re-indexed.

### **A few honest limitations to acknowledge**

**Large monorepos hit manifest size limits.** A 100k-file repo with full Layer 5 indexing produces a manifest in the tens of MB. At that point you split the manifest hierarchically — one root manifest plus per-module manifests, mirroring the directory tree. Loading becomes lazy: only fetch sub-manifests for modules the agent touches.

**Force-pushes break ref\_count.** When someone force-pushes, manifests pointing at orphaned commits become unreachable. Your GC needs to handle this — periodically scan reachable refs and decrement counts for unreachable manifest entries.

**Non-git VCS users get nothing.** This design is git-specific. Mercurial, Perforce, Fossil users would need a different sync layer. That's probably fine for an MVP since git dominates, but worth flagging.

**Submodules are awkward.** A repo with submodules has multiple "memory roots" that need coordination. I'd just punt on this for v1 — index each submodule independently and let users navigate manually.

### **What I'd build first**

Concretely, the MVP for git-sync:

1. The manifest format and a CLI command to read/write it (`memory manifest dump`, `memory manifest apply`)  
2. Three git hooks: post-commit, post-checkout, pre-push  
3. Content-addressed upload/download in your DB, gated by repo access  
4. A simple "newest wins" merge driver, with LLM-merge as opt-in  
5. The staleness indicator on read operations

That gets you working git sync in maybe another 1500 lines on top of the memory system itself. The conflict resolution UX, hierarchical manifests, and submodule support all come later as you see real usage patterns.

**Indexing a Blank or Brand-New Project**

Everything we've designed so far assumes there is a codebase to index. The Job Planner walks an existing tree; the workers summarize existing functions; git hooks react to commits that change existing files. None of that fires on day 0 of a fresh `mkdir my-project && cd my-project`. The cold-start regime has different economics than the steady-state regime, and treating them the same way is how memory systems become "always on, always wasteful."

### **The break-even framing**

Memory pays off when reading the codebase to answer a question costs more tokens than reading the relevant summaries instead. That's a function of project size:

* **Empty project (0 files):** memory cost = 0, codebase cost = 0. Nothing to do.
* **Tiny project (\~5 files, \~500 LOC):** the agent can read every file in under 2k tokens. Any summary layer added on top is pure overhead.
* **Small project (\~50 files, \~10k LOC):** still cheap to read selectively. Memory might help, but the indexing cost has to come out of the savings.
* **Medium and up (\>500 files):** memory pays off clearly — full-codebase reads are infeasible.

The system should match its weight to the regime it's in. **Indexing a blank project the same way you'd index VS Code is the wrong default** — you'd pay LLM tokens to summarize a 10-line file whose summary is longer than the file. Net negative. So the design question isn't "how do we run the existing pipeline on a blank project?" — it's "what does each regime look like, and how does the system promote itself between them as the project grows?"

### **Three regimes**

**Regime 1 — Seed (day 0, no real code yet).** The user has just run `memory init`. There is nothing for an LLM to summarize. The only memory worth capturing is *intent* — what the user is building, why, in what stack. This must come from the user, because no static analyzer can extract intent from emptiness, and an LLM-generated guess from an empty README is worse than nothing.

**Regime 2 — Lightweight (project has files, but reading it is still cheap).** Below some threshold (default \~10k LOC or \~50 source files). Memory exists, but it's *rule-based*: filenames, imports, exports, line counts. No LLM-generated summaries yet because the cost-to-value ratio is bad. The agent gets a cheap directory map plus the user's seed intent, which is already enough to navigate.

**Regime 3 — Indexed (project has crossed the threshold).** This is where the existing pipeline applies — Job Planner, workers, cascading summaries, hierarchical manifest. Promotion is one-way (downgrade only on explicit `memory reset`).

Each regime has a clear handoff to the next. You don't run regime-3 machinery in regime 1\.

### **What `memory init` actually does**

The init command runs once when a user opts in (either at `git init` time via a flag, or any time afterward). It is sub-second and zero-LLM by default:

1. **Detect what's already there.** If the directory has a `package.json`, `pyproject.toml`, `Cargo.toml`, `go.mod`, etc., extract known facts: language, framework, dependencies, declared entry points. These are *facts*, not summaries — store them directly without LLM.

2. **Match against scaffold fingerprints.** If the structure matches a known template (`create-react-app`, `vite`, `next`, `django-admin startproject`, `cargo new`, `npm init -y`, FastAPI starter, etc.), the system already knows what most files do. Use stock template summaries instead of generating fresh ones — `src/index.tsx` in a CRA project doesn't need a custom Layer 3 summary the first time anyone runs init on a CRA app. Stock summaries ship with the system; the user pays nothing for them.

3. **Solicit intent.** Prompt the user (interactively, or via `memory init --purpose "..."`) for the things tooling can't infer:
   * One-line project purpose
   * Target users / consumers
   * Key non-functional requirements (latency, offline, compliance, etc.)
   * Anything they want the agent to know on day 1

   This becomes the seed Layer 0 / Layer 1 content. **It is not written by an LLM.** It is what the user actually means; an LLM would just guess plausibly.

4. **Write the seed manifest.** A minimal `.memory/manifest.json` with the Layer 0 node, a Layer 1 node per detected codebase, regime metadata, and (if scaffold detected) the stock template's manifest entries.

5. **Install git hooks.** Same as the existing design, but in regime 1 / 2 the post-commit hook just updates the rule-based map — it doesn't trigger LLM workers.

Optional `--infer-purpose` reads the README and proposes intent for the user to confirm. Default off — confirmed LLM-suggested intent is fine, but auto-applied LLM intent that sounds plausible but is subtly wrong contaminates Layer 0 forever.

### **Regime 2: rule-based memory**

Between init and full indexing, the memory layer is essentially a glorified file index plus the user's seed intent. Concretely:

* **File-level "summaries"** are constructed deterministically: `"<language> file with <N> exports: <export names>. Imports: <package names>. <line count> lines."` No LLM. Updated on every save by the git hook or filesystem watcher.
* **Symbol-level entries (Layer 4 / 5\) are skipped entirely** — at this size, the agent can read the whole file when it needs to, so per-symbol memory is overhead with no payoff.
* **Module-level summaries** are concatenated file summaries, capped at some token budget. Also rule-based.
* **Layer 0 and Layer 1** stay user-authored; they only update when the user runs `memory edit` to revise intent.

This regime is essentially free to maintain. A 1000-file project at this stage still has a manifest under 100KB and zero LLM cost. The key insight: **at this scale, the agent doesn't need clever summaries — it needs a fast index of what exists where.** Rule-based memory is good enough, and good-enough now beats perfect later.

### **Promotion to regime 3**

Two triggers move a project from lightweight to indexed:

1. **Size threshold crossed** — total LOC \> \~10k, OR file count \> \~50, OR any single file \> \~500 LOC (god-files justify their own indexing even in tiny projects). These thresholds live in `.memory/config.json` and are config, not hardcoded.

2. **User explicitly opts in** — `memory index` runs the full pipeline regardless of size. Useful for users who know they're about to grow fast or who want full memory from the start.

Promotion runs the existing Job Planner over the whole project, queues the workers, cascades summaries up. Importantly: **the user's seed intent from regime 1 is preserved as Layer 0 / Layer 1 content and not regenerated.** The LLM cascades up through Layers 5 → 4 → 3 → 2, but stops at Layer 1's user-authored summary unless the user passes `--regenerate-all`. This preserves the most valuable memory (user intent) across the regime transition.

### **Why not just JIT-index everything?**

A reasonable alternative: don't have regimes at all. Just index a node the first time an agent asks about it. JIT indexing.

The problem is twofold. First, JIT makes the *first* query for any node slow — you pay LLM latency on the read path, which is exactly what we said memory should not do. Second, JIT can't produce the cascading summaries that make Layer 2 / 3 useful — you can't summarize a module from its files until those files have summaries, so there's no cheap "give me an overview of `auth/`" until you've materialized the whole subtree on demand, which means a single high-level query can trigger dozens of LLM calls before it returns.

Eager indexing once promotion fires gives you the right answer: cheap reads, fully-cascaded summaries, and you only pay the indexing cost when the project is actually big enough to justify it. JIT is still useful as a *fallback* within regime 3 — if an agent asks about a node that's marked stale or that was below the per-file threshold and got skipped, JIT-index it on demand. But it shouldn't be the primary mechanism.

### **Special cases worth handling**

**Existing project, first-time `memory init`.** Different from blank project — there is already a codebase, just no memory yet. Detect by counting non-empty source files at init time. Above the regime-3 threshold, skip regimes 1 / 2 and go straight to full indexing (still soliciting user intent for Layer 0 / 1 first, since the indexer can't produce that).

**Cloned repo with upstream manifest.** Already in regime 3. The flow is the existing pull-from-DB-by-hash sync — no indexing, just content fetch. The user is *consuming* memory someone else generated, which is the cheapest path of all.

**Monorepo with one new package.** If the project is already in regime 3 and the user adds a new empty package (e.g., `packages/new-thing/`), don't redo full indexing on the parent. Treat the new package as a regime-1 sub-project that gets its own seed and grows independently. Most of the existing manifest is unaffected, and the new package promotes through regimes on its own schedule.

**README-only repo (common pre-MVP).** Treat as regime 1 with the README feeding seed intent. Optional `--infer-purpose` is most useful here, since a README often contains exactly the user-intent content we'd otherwise solicit interactively. Even so, surface the proposed Layer 0 for confirmation rather than auto-applying.

**Forking from a template.** The user clones a "starter kit" repo. The template's stock memory (if present) is the starting manifest; the user's `memory init` adds their project-specific intent on top, leaving the template's structural summaries intact.

### **What `memory init` deliberately should not do**

* **Don't auto-summarize the README into Layer 0\.** Use it as a *suggestion* for the user to confirm. LLM-generated intent that sounds plausible but is subtly wrong is worse than no intent, and Layer 0 contamination compounds upward through every cascade afterward.
* **Don't index speculatively.** If the user runs `memory init` on a 200-file project but only ever works in two modules, the eager index of the other 198 files was wasted tokens.
* **Don't require LLM access at init.** The init flow should work fully offline with no API key configured. LLMs only enter at promotion to regime 3, or when the user explicitly opts into LLM-assisted intent inference.

### **The one-line summary**

*Match the system's weight to the project's size.* Seed regime is user-authored intent. Lightweight regime is rule-based file maps. Indexed regime is the full pipeline. Promotion is automatic on threshold or explicit on command, and the most valuable memory (user intent) survives every transition.

### **What to build first**

The cold-start MVP is small:

1. The `memory init` command — scaffold detection, intent prompt, manifest writer. Zero LLM.
2. The rule-based file-summary generator and the regime-2 git hook that keeps it fresh.
3. The promotion check — run on every commit hook, fire `memory index` when thresholds cross.
4. Stock template manifests for the top \~10 scaffolds (CRA, Vite, Next, Django, FastAPI, Cargo, Go module, etc.).

That's maybe 400–600 lines on top of the existing system. The expensive parts (Job Planner, worker pool, cascading summarization) already exist for regime 3 — we're just gating when they run.

