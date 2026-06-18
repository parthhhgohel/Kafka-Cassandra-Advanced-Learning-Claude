import React, { useEffect, useState } from 'react'
import toast from 'react-hot-toast'
import { kafkaApi } from '../api/index.js'
import { Plus, Trash2, RefreshCw, ChevronDown, ChevronUp } from 'lucide-react'

export default function KafkaTopics() {
  const [topics, setTopics] = useState([])
  const [loading, setLoading] = useState(true)
  const [expanded, setExpanded] = useState(null)
  const [form, setForm] = useState({ name: '', num_partitions: 3, replication_factor: 1, cleanup_policy: 'delete' })
  const [creating, setCreating] = useState(false)
  const [showForm, setShowForm] = useState(false)

  const load = () => {
    setLoading(true)
    kafkaApi.listTopics()
      .then(r => setTopics(r.data.topics || []))
      .catch(() => toast.error('Failed to load topics'))
      .finally(() => setLoading(false))
  }

  useEffect(() => { load() }, [])

  const create = async () => {
    if (!form.name) return toast.error('Topic name required')
    setCreating(true)
    try {
      const r = await kafkaApi.createTopic(form)
      if (r.data.success) { toast.success(`Topic "${form.name}" created`); load(); setShowForm(false); setForm({ name: '', num_partitions: 3, replication_factor: 1, cleanup_policy: 'delete' }) }
      else toast.error(r.data.error || 'Failed to create topic')
    } catch (e) { toast.error(e.response?.data?.name?.[0] || 'Error creating topic') }
    finally { setCreating(false) }
  }

  const deleteTopic = async (name) => {
    if (!confirm(`Delete topic "${name}"? All messages will be lost.`)) return
    try {
      await kafkaApi.deleteTopic(name)
      toast.success(`Topic "${name}" deleted`)
      load()
    } catch { toast.error('Failed to delete topic') }
  }

  return (
    <div className="space-y-5">
      <div className="flex items-center justify-between">
        <div>
          <h2 className="text-xl font-bold text-white">Kafka Topics</h2>
          <p className="text-sm text-slate-400">Create and manage Kafka topics (named streams of messages)</p>
        </div>
        <div className="flex gap-2">
          <button onClick={load} className="btn-secondary flex items-center gap-2"><RefreshCw size={14} /> Refresh</button>
          <button onClick={() => setShowForm(!showForm)} className="btn-primary flex items-center gap-2"><Plus size={14} /> New Topic</button>
        </div>
      </div>

      {showForm && (
        <div className="card border-orange-500/30">
          <h3 className="font-semibold text-white mb-4">Create Topic</h3>
          <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
            <div>
              <label className="label">Topic Name</label>
              <input className="input" placeholder="e.g. platform.orders" value={form.name} onChange={e => setForm({ ...form, name: e.target.value })} />
              <p className="text-xs text-slate-500 mt-1">Alphanumeric, dots, hyphens, underscores only</p>
            </div>
            <div>
              <label className="label">Partitions</label>
              <input type="number" className="input" min={1} max={100} value={form.num_partitions} onChange={e => setForm({ ...form, num_partitions: +e.target.value })} />
              <p className="text-xs text-slate-500 mt-1">More partitions = more parallel consumers</p>
            </div>
            <div>
              <label className="label">Replication Factor</label>
              <input type="number" className="input" min={1} max={3} value={form.replication_factor} onChange={e => setForm({ ...form, replication_factor: +e.target.value })} />
              <p className="text-xs text-slate-500 mt-1">Must be ≤ broker count (1 in dev)</p>
            </div>
            <div>
              <label className="label">Cleanup Policy</label>
              <select className="input" value={form.cleanup_policy} onChange={e => setForm({ ...form, cleanup_policy: e.target.value })}>
                <option value="delete">delete (expire by age)</option>
                <option value="compact">compact (keep latest per key)</option>
              </select>
            </div>
          </div>
          <div className="flex gap-2 mt-4">
            <button onClick={create} disabled={creating} className="btn-primary">{creating ? 'Creating...' : 'Create Topic'}</button>
            <button onClick={() => setShowForm(false)} className="btn-secondary">Cancel</button>
          </div>
        </div>
      )}

      {loading ? (
        <div className="text-slate-400 animate-pulse">Loading topics...</div>
      ) : topics.length === 0 ? (
        <div className="card text-center py-12">
          <p className="text-slate-500">No topics found. Create your first topic above!</p>
        </div>
      ) : (
        <div className="space-y-2">
          {topics.map(topic => (
            <div key={topic.name} className="card">
              <div className="flex items-center justify-between">
                <div className="flex items-center gap-3">
                  <button onClick={() => setExpanded(expanded === topic.name ? null : topic.name)} className="text-slate-400 hover:text-white">
                    {expanded === topic.name ? <ChevronUp size={16} /> : <ChevronDown size={16} />}
                  </button>
                  <span className="font-mono text-orange-300 text-sm">{topic.name}</span>
                  <span className="badge-blue">{topic.num_partitions} partitions</span>
                </div>
                <button onClick={() => deleteTopic(topic.name)} className="text-slate-500 hover:text-red-400 transition-colors p-1"><Trash2 size={14} /></button>
              </div>

              {expanded === topic.name && (
                <div className="mt-4 border-t border-slate-700 pt-4">
                  <p className="text-xs text-slate-500 mb-3">Partition details (leader broker, replicas, in-sync replicas):</p>
                  <div className="overflow-x-auto">
                    <table className="w-full text-xs">
                      <thead>
                        <tr className="text-slate-500 text-left border-b border-slate-700">
                          <th className="pb-2 pr-4">Partition</th>
                          <th className="pb-2 pr-4">Leader</th>
                          <th className="pb-2 pr-4">Replicas</th>
                          <th className="pb-2">ISR</th>
                        </tr>
                      </thead>
                      <tbody className="divide-y divide-slate-800">
                        {(topic.partitions || []).map(p => (
                          <tr key={p.partition_id}>
                            <td className="py-1.5 pr-4 text-slate-300">P{p.partition_id}</td>
                            <td className="py-1.5 pr-4 text-green-400">Broker {p.leader}</td>
                            <td className="py-1.5 pr-4 text-slate-400">[{p.replicas.join(', ')}]</td>
                            <td className="py-1.5 text-blue-400">[{p.isr.join(', ')}]</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </div>
              )}
            </div>
          ))}
        </div>
      )}
    </div>
  )
}
