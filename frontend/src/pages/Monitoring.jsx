import React, { useEffect, useState } from 'react'
import { monitoringApi } from '../api/index.js'
import { Activity, RefreshCw, CheckCircle, XCircle, AlertTriangle } from 'lucide-react'

function StatusDot({ status }) {
  if (status === 'healthy') return <CheckCircle size={14} className="text-green-400" />
  if (status === 'warning') return <AlertTriangle size={14} className="text-yellow-400" />
  return <XCircle size={14} className="text-red-400" />
}

export default function MonitoringPage() {
  const [health, setHealth] = useState(null)
  const [kafkaMetrics, setKafkaMetrics] = useState(null)
  const [lag, setLag] = useState(null)
  const [loading, setLoading] = useState(true)

  const load = async () => {
    setLoading(true)
    try {
      const [h, k, l] = await Promise.all([
        monitoringApi.health(),
        monitoringApi.kafkaMetrics(),
        monitoringApi.consumerLag(),
      ])
      setHealth(h.data)
      setKafkaMetrics(k.data)
      setLag(l.data)
    } catch { }
    finally { setLoading(false) }
  }

  useEffect(() => { load() }, [])

  if (loading) return <p className="text-slate-400 animate-pulse">Loading metrics...</p>

  return (
    <div className="space-y-5">
      <div className="flex items-center justify-between">
        <div>
          <h2 className="text-xl font-bold text-white">Health & Metrics</h2>
          <p className="text-sm text-slate-400">Real-time Kafka and Cassandra observability</p>
        </div>
        <button onClick={load} className="btn-secondary flex items-center gap-2"><RefreshCw size={14} /> Refresh</button>
      </div>

      {health && (
        <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
          {Object.entries(health.components || {}).map(([name, info]) => (
            <div key={name} className="card flex items-center gap-4">
              <StatusDot status={info.status} />
              <div className="flex-1">
                <p className="font-semibold text-white capitalize">{name}</p>
                <p className="text-xs text-slate-400">Latency: {info.latency_ms}ms</p>
                {info.error && <p className="text-xs text-red-400">{info.error}</p>}
              </div>
              <span className={`text-xs font-medium ${info.status === 'healthy' ? 'text-green-400' : 'text-red-400'}`}>
                {info.status.toUpperCase()}
              </span>
            </div>
          ))}
        </div>
      )}

      {kafkaMetrics && (
        <div className="card">
          <h3 className="font-semibold text-white mb-3 flex items-center gap-2"><Activity size={16} className="text-orange-400" /> Kafka Topics</h3>
          <div className="overflow-x-auto">
            <table className="w-full text-xs">
              <thead><tr className="text-slate-500 text-left border-b border-slate-700">
                <th className="pb-2 pr-4">Topic</th><th className="pb-2 pr-4">Partitions</th><th className="pb-2">Total Messages</th>
              </tr></thead>
              <tbody className="divide-y divide-slate-800">
                {(kafkaMetrics.topics || []).map(t => (
                  <tr key={t.name}>
                    <td className="py-2 pr-4 font-mono text-orange-300">{t.name}</td>
                    <td className="py-2 pr-4 text-slate-300">{t.num_partitions}</td>
                    <td className="py-2 text-green-400">{t.total_messages ?? '—'}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {lag && lag.consumer_lag_report?.length > 0 && (
        <div className="card">
          <h3 className="font-semibold text-white mb-3">Consumer Lag Report</h3>
          <div className="space-y-3">
            {lag.consumer_lag_report.map(g => (
              <div key={g.group_id} className="bg-slate-900 rounded-lg p-3">
                <div className="flex items-center justify-between mb-2">
                  <span className="font-mono text-sm text-slate-200">{g.group_id}</span>
                  <div className="flex items-center gap-2">
                    <span className="text-xs text-slate-400">Total lag: <span className="text-white font-bold">{g.total_lag}</span></span>
                    <StatusDot status={g.status || 'healthy'} />
                  </div>
                </div>
                {g.partitions?.length > 0 && (
                  <div className="overflow-x-auto">
                    <table className="w-full text-xs">
                      <thead><tr className="text-slate-600 text-left">
                        <th className="pr-3">Topic</th><th className="pr-3">Partition</th><th className="pr-3">Committed</th><th className="pr-3">End</th><th>Lag</th>
                      </tr></thead>
                      <tbody>
                        {g.partitions.map((p, i) => (
                          <tr key={i} className="text-slate-400">
                            <td className="pr-3 font-mono text-orange-300">{p.topic}</td>
                            <td className="pr-3">P{p.partition}</td>
                            <td className="pr-3">{p.committed_offset}</td>
                            <td className="pr-3">{p.end_offset}</td>
                            <td><span className={p.lag === 0 ? 'text-green-400' : 'text-yellow-400'}>{p.lag}</span></td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                )}
              </div>
            ))}
          </div>
        </div>
      )}
    </div>
  )
}
