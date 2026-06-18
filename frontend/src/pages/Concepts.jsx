import React, { useState } from 'react'
import { BookOpen, ChevronDown, ChevronUp } from 'lucide-react'

const KAFKA_CONCEPTS = [
  { title: 'Topic', color: 'orange', desc: 'Named channel for messages — like a WhatsApp group or database table. Messages are immutable and stored on disk. Multiple producers and consumers can use the same topic.', code: '# Create a topic with 3 partitions\nkafka-topics.sh --create --topic platform.orders \\\n  --partitions 3 --replication-factor 1' },
  { title: 'Partition', color: 'blue', desc: 'Ordered, immutable log within a topic. The unit of parallelism. More partitions → more consumers can work in parallel. Order is guaranteed WITHIN a partition, not across partitions.', code: 'Topic: platform.orders\n├── Partition 0: [msg@0, msg@1, msg@2, ...]\n├── Partition 1: [msg@0, msg@1, ...]\n└── Partition 2: [msg@0, ...]' },
  { title: 'Offset', color: 'green', desc: 'Auto-incrementing integer identifying a message\'s position within a partition. Starts at 0. Consumers track their position using offsets — committing an offset marks messages as processed.', code: 'Partition 0: offset 0, 1, 2, 3, 4...\nConsumer committed offset: 3\n→ Consumer has processed messages 0-2\n→ Will next read offset 3' },
  { title: 'Producer', color: 'purple', desc: 'Client that appends messages to topics. Messages can be routed by key (same key → same partition for ordering), round-robin, or explicit partition number.', code: '# Key-based routing (ordering guarantee):\nproducer.send("orders", key="user_123", value=order)\n# All "user_123" events → same partition → ordered!' },
  { title: 'Consumer Group', color: 'orange', desc: 'Set of consumers sharing work. Each partition is consumed by EXACTLY ONE consumer in the group. Adding consumers scales processing horizontally up to the partition count.', code: 'Topic: 3 partitions\nGroup A (2 consumers):\n  Consumer 1: P0, P1\n  Consumer 2: P2\n\nGroup B (independent):\n  Consumer 3: P0, P1, P2 (all of them)' },
  { title: 'Replication', color: 'blue', desc: 'Each partition is copied to multiple brokers. Leader handles reads/writes. Followers take over if leader fails. ISR = In-Sync Replicas (fully caught up with leader).', code: 'RF=3: Partition 0 lives on Broker 1 (leader),\n       Broker 2 (follower), Broker 3 (follower)\n\nIf Broker 1 dies → Broker 2 becomes leader.' },
  { title: 'Consumer Lag', color: 'red', desc: 'How far behind a consumer is. Lag = end_offset - committed_offset. High lag = consumers can\'t keep up. Fix: add more consumers, optimize processing, or increase partitions.', code: 'End offset (latest):   1000\nCommitted offset:       750\nLag:                    250  ← 250 unprocessed msgs' },
  { title: 'Log Compaction', color: 'green', desc: 'Alternative to time-based retention. With cleanup.policy=compact, Kafka keeps only the LATEST message per key. Perfect for user profiles, state snapshots.', code: 'Key "user_1": [{"name":"Alice"}, {"name":"Alicia"}]\nAfter compaction: [{"name":"Alicia"}]\n→ Only latest state per user is kept' },
]

const CASSANDRA_CONCEPTS = [
  { title: 'Keyspace', color: 'orange', desc: 'Namespace containing tables — like a database/schema in SQL. Defines replication strategy and factor for all tables inside it.', code: 'CREATE KEYSPACE shop\nWITH REPLICATION = {\n  "class": "NetworkTopologyStrategy",\n  "datacenter1": 3\n};' },
  { title: 'Partition Key', color: 'blue', desc: 'Determines which node stores the row (via consistent hashing). ALL queries must include the partition key in the WHERE clause. Design it around your most common query!', code: '-- Good: partition key in WHERE = fast!\nSELECT * FROM orders WHERE order_id = ?;\n\n-- Bad: no partition key = full cluster scan!\nSELECT * FROM orders;  -- never do this!' },
  { title: 'Clustering Key', color: 'green', desc: 'Sorts rows WITHIN a partition. Enables range queries on rows inside one partition. Defined in PRIMARY KEY after partition key.', code: 'PRIMARY KEY (user_id, created_at, order_id)\n                ↑           ↑\n           partition    clustering\n\nQuery: WHERE user_id=? AND created_at > ?\n→ Returns orders for user, sorted by date' },
  { title: 'Denormalization', color: 'purple', desc: 'Store the same data in multiple tables, each optimized for a different query. No JOINs in Cassandra — you copy data instead. More storage, but read performance is excellent.', code: '-- Table for: "get order by id"\nCREATE TABLE orders (order_id UUID PRIMARY KEY, ...);\n\n-- Same data for: "get user\'s orders"\nCREATE TABLE orders_by_user\n  (user_id TEXT, order_id UUID, ...,\n   PRIMARY KEY (user_id, created_at));' },
  { title: 'Consistency Levels', color: 'orange', desc: 'CAP theorem trade-off. ONE = fastest (1 replica). QUORUM = majority. ALL = all replicas. More replicas = more consistent but slower. Production standard: LOCAL_QUORUM for writes, LOCAL_ONE for reads.', code: 'session.execute(query,\n  consistency_level=ConsistencyLevel.QUORUM)\n\n-- QUORUM formula: floor(RF/2) + 1\n-- RF=3: floor(3/2)+1 = 2 replicas must respond' },
  { title: 'TTL (Time To Live)', color: 'blue', desc: 'Auto-expiring rows. Cassandra deletes them after TTL seconds — no cron jobs needed. Great for sessions, OTPs, cache entries, rate limit counters.', code: 'INSERT INTO sessions (id, user_id, data)\nVALUES (?, ?, ?)\nUSING TTL 3600;  -- expires in 1 hour\n\n-- After 1 hour: row is invisible and\n-- physically removed during compaction' },
  { title: 'LWT (Lightweight Transactions)', color: 'red', desc: 'Compare-And-Set operations (IF condition). Prevents race conditions. Uses Paxos protocol — 4 network round-trips. Use sparingly — expensive but provides linearizable consistency.', code: 'UPDATE orders SET status = "processing"\nWHERE order_id = ?\nIF status = "pending";  -- only if currently pending\n\n-- Returns: [applied: true/false, current_values...]' },
  { title: 'Write Path', color: 'green', desc: 'Writes go to commit log (WAL for crash recovery) → MemTable (in-memory) → SSTable (immutable disk file on flush). Compaction periodically merges SSTables and removes tombstones.', code: 'Write → Commit Log (crash recovery WAL)\n     → MemTable (in-memory, fast)\n     → [flush when full]\n     → SSTable (immutable, sorted, on disk)\n     → [compaction merges SSTables]' },
]

function ConceptCard({ concept }) {
  const [open, setOpen] = useState(false)
  const colors = { orange: 'border-orange-500/40 bg-orange-500/5', blue: 'border-blue-500/40 bg-blue-500/5', green: 'border-green-500/40 bg-green-500/5', purple: 'border-purple-500/40 bg-purple-500/5', red: 'border-red-500/40 bg-red-500/5' }
  const textColors = { orange: 'text-orange-400', blue: 'text-blue-400', green: 'text-green-400', purple: 'text-purple-400', red: 'text-red-400' }
  return (
    <div className={`border rounded-xl p-4 cursor-pointer transition-all ${colors[concept.color]}`} onClick={() => setOpen(!open)}>
      <div className="flex items-center justify-between">
        <h4 className={`font-semibold ${textColors[concept.color]}`}>{concept.title}</h4>
        {open ? <ChevronUp size={14} className="text-slate-500" /> : <ChevronDown size={14} className="text-slate-500" />}
      </div>
      {!open && <p className="text-xs text-slate-400 mt-1 line-clamp-2">{concept.desc}</p>}
      {open && (
        <div className="mt-3 space-y-3">
          <p className="text-sm text-slate-300">{concept.desc}</p>
          <pre className="bg-slate-950 rounded-lg p-3 text-xs text-slate-300 overflow-x-auto whitespace-pre-wrap">{concept.code}</pre>
        </div>
      )}
    </div>
  )
}

export default function ConceptsPage() {
  const [tab, setTab] = useState('kafka')
  return (
    <div className="space-y-5">
      <div>
        <h2 className="text-xl font-bold text-white flex items-center gap-2"><BookOpen size={20} className="text-orange-400" /> Learn: Kafka & Cassandra</h2>
        <p className="text-sm text-slate-400 mt-1">Click any concept card to expand with details and CQL/code examples</p>
      </div>
      <div className="flex gap-2 border-b border-slate-700 pb-1">
        {[['kafka','⚡ Kafka Concepts'], ['cassandra','🗄 Cassandra Concepts']].map(([id, label]) => (
          <button key={id} onClick={() => setTab(id)}
            className={`px-4 py-2 text-sm rounded-t-lg transition-colors ${tab === id ? 'bg-orange-500/20 text-orange-400 border-b-2 border-orange-500' : 'text-slate-400 hover:text-slate-200'}`}>{label}</button>
        ))}
      </div>
      <div className="grid grid-cols-1 md:grid-cols-2 gap-3">
        {(tab === 'kafka' ? KAFKA_CONCEPTS : CASSANDRA_CONCEPTS).map(c => <ConceptCard key={c.title} concept={c} />)}
      </div>
    </div>
  )
}
