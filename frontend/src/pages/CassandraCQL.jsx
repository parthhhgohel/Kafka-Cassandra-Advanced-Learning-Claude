import React, { useState } from 'react'
import toast from 'react-hot-toast'
import { cassandraApi } from '../api/index.js'
import { Terminal, Play } from 'lucide-react'

const EXAMPLES = [
  { label: 'All orders', cql: 'SELECT * FROM orders LIMIT 10' },
  { label: 'Kafka events (partition 0)', cql: "SELECT * FROM kafka_events WHERE topic = 'platform.orders' AND partition = 0 LIMIT 10" },
  { label: 'System tables', cql: "SELECT table_name FROM system_schema.tables WHERE keyspace_name = 'kafka_learn'" },
  { label: 'User sessions', cql: 'SELECT * FROM user_sessions LIMIT 10' },
  { label: 'Audit log', cql: "SELECT * FROM audit_log WHERE entity_type = 'order' AND entity_id = 'order_001' LIMIT 10" },
  { label: 'Counters', cql: "SELECT * FROM page_counters WHERE page_id = 'homepage'" },
]

export default function CassandraCQL() {
  const [cql, setCql] = useState('SELECT * FROM orders LIMIT 10')
  const [result, setResult] = useState(null)
  const [loading, setLoading] = useState(false)

  const run = async () => {
    setLoading(true); setResult(null)
    try {
      const r = await cassandraApi.executeCQL({ cql })
      setResult(r.data)
      toast.success(`${r.data.row_count} rows returned`)
    } catch (e) { toast.error(e.response?.data?.error || 'CQL error') }
    finally { setLoading(false) }
  }

  return (
    <div className="space-y-5">
      <div>
        <h2 className="text-xl font-bold text-white">Raw CQL Executor</h2>
        <p className="text-sm text-slate-400">Execute CQL SELECT statements directly on Cassandra (read-only)</p>
      </div>
      <div className="card">
        <div className="flex items-center gap-2 mb-3">
          <Terminal size={16} className="text-orange-400" />
          <span className="font-semibold text-white">CQL Query</span>
          <span className="badge-yellow ml-auto">SELECT only</span>
        </div>
        <textarea className="input font-mono text-sm" rows={4} value={cql} onChange={e => setCql(e.target.value)} spellCheck={false} />
        <div className="flex gap-3 mt-3 flex-wrap">
          <button onClick={run} disabled={loading} className="btn-primary flex items-center gap-2"><Play size={14} />{loading ? 'Running...' : 'Execute'}</button>
          <div className="flex gap-2 flex-wrap">
            {EXAMPLES.map(ex => (
              <button key={ex.label} onClick={() => setCql(ex.cql)} className="btn-secondary text-xs">{ex.label}</button>
            ))}
          </div>
        </div>
      </div>
      {result && (
        <div className="card">
          <p className="text-xs text-slate-400 mb-3">{result.row_count} rows returned</p>
          {result.rows.length === 0 ? <p className="text-slate-500 text-sm">No rows returned</p> : (
            <div className="overflow-x-auto">
              <table className="w-full text-xs">
                <thead>
                  <tr className="text-slate-500 text-left border-b border-slate-700">
                    {Object.keys(result.rows[0]).map(k => <th key={k} className="pb-2 pr-4 whitespace-nowrap">{k}</th>)}
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-800">
                  {result.rows.map((row, i) => (
                    <tr key={i} className="hover:bg-slate-700/20">
                      {Object.values(row).map((v, j) => (
                        <td key={j} className="py-1.5 pr-4 text-slate-300 max-w-xs truncate" title={JSON.stringify(v)}>
                          {v === null ? <span className="text-slate-600">null</span> : String(v).slice(0, 60)}
                        </td>
                      ))}
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </div>
      )}
    </div>
  )
}
