// CassandraAudit.jsx
import React, { useState } from 'react'
import toast from 'react-hot-toast'
import { cassandraApi } from '../api/index.js'
import { FileText, Plus, Search } from 'lucide-react'

export default function CassandraAudit() {
  const [form, setForm] = useState({ entity_type: 'order', entity_id: 'order_001', action: 'status_changed', user_id: 'admin', details: '{"from":"pending","to":"confirmed"}', ip_address: '10.0.0.1' })
  const [search, setSearch] = useState({ entity_type: 'order', entity_id: 'order_001' })
  const [entries, setEntries] = useState([])

  const log = async () => {
    let details = {}
    try { details = JSON.parse(form.details) } catch { }
    try {
      await cassandraApi.logAudit({ ...form, details })
      toast.success('Audit event logged')
    } catch { toast.error('Failed') }
  }

  const fetch = async () => {
    try {
      const r = await cassandraApi.getAuditLog(search.entity_type, search.entity_id)
      setEntries(r.data.entries || [])
      toast.success(`Found ${r.data.count} entries`)
    } catch { toast.error('Failed') }
  }

  return (
    <div className="space-y-5">
      <div>
        <h2 className="text-xl font-bold text-white">Audit Log (Time-Series)</h2>
        <p className="text-sm text-slate-400">Cassandra time-series pattern: partition by entity, cluster by timestamp</p>
      </div>
      <div className="card bg-slate-900/50 text-xs text-slate-400 space-y-1">
        <p className="text-slate-300 font-semibold">💡 Time-Series Pattern</p>
        <p>Partition key: <code className="text-orange-300">(entity_type, entity_id)</code> → all events for one entity on same node</p>
        <p>Clustering key: <code className="text-orange-300">event_time DESC</code> → newest first, stored sorted, no ORDER BY needed</p>
        <p>Wide rows: one partition holds millions of events (efficient for time-series)</p>
      </div>
      <div className="card space-y-4">
        <h3 className="font-semibold text-white flex items-center gap-2"><Plus size={16} className="text-orange-400" /> Log Event</h3>
        <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
          <div><label className="label">Entity Type</label><input className="input" value={form.entity_type} onChange={e => setForm({ ...form, entity_type: e.target.value })} /></div>
          <div><label className="label">Entity ID</label><input className="input" value={form.entity_id} onChange={e => setForm({ ...form, entity_id: e.target.value })} /></div>
          <div><label className="label">Action</label><input className="input" value={form.action} onChange={e => setForm({ ...form, action: e.target.value })} /></div>
          <div><label className="label">User ID</label><input className="input" value={form.user_id} onChange={e => setForm({ ...form, user_id: e.target.value })} /></div>
          <div className="sm:col-span-2"><label className="label">Details (JSON)</label><input className="input font-mono text-xs" value={form.details} onChange={e => setForm({ ...form, details: e.target.value })} /></div>
        </div>
        <button onClick={log} className="btn-primary flex items-center gap-2"><FileText size={14} /> Log Event</button>
      </div>
      <div className="card space-y-3">
        <h3 className="font-semibold text-white flex items-center gap-2"><Search size={16} className="text-orange-400" /> Query Audit Log</h3>
        <div className="flex gap-3 flex-wrap">
          <input className="input max-w-xs" placeholder="entity_type" value={search.entity_type} onChange={e => setSearch({ ...search, entity_type: e.target.value })} />
          <input className="input max-w-xs" placeholder="entity_id" value={search.entity_id} onChange={e => setSearch({ ...search, entity_id: e.target.value })} />
          <button onClick={fetch} className="btn-primary">Fetch</button>
        </div>
        {entries.length > 0 && (
          <div className="space-y-2 max-h-64 overflow-y-auto">
            {entries.map((e, i) => (
              <div key={i} className="bg-slate-900 rounded-lg p-3 text-xs flex gap-4">
                <span className="text-slate-500 whitespace-nowrap">{new Date(e.event_time).toLocaleTimeString()}</span>
                <span className="text-orange-300">{e.action}</span>
                <span className="text-slate-400">by {e.user_id}</span>
                <span className="text-slate-500 ml-auto">{e.details}</span>
              </div>
            ))}
          </div>
        )}
      </div>
    </div>
  )
}
