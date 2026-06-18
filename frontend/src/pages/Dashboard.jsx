import React, { useEffect, useState } from 'react'
import { monitoringApi, kafkaApi } from '../api/index.js'
import { Activity, Radio, Database, AlertTriangle, CheckCircle, XCircle } from 'lucide-react'

function StatCard({ title, value, sub, color = 'orange', icon: Icon }) {
  const colors = {
    orange: 'text-orange-400',
    green: 'text-green-400',
    blue: 'text-blue-400',
    purple: 'text-purple-400',
  }
  return (
    <div className="card flex items-center gap-4">
      <div className={`p-3 rounded-lg bg-slate-700/50 ${colors[color]}`}>
        <Icon size={22} />
      </div>
      <div>
        <p className="text-xs text-slate-500">{title}</p>
        <p className={`text-2xl font-bold ${colors[color]}`}>{value}</p>
        {sub && <p className="text-xs text-slate-500 mt-0.5">{sub}</p>}
      </div>
    </div>
  )
}

function StatusBadge({ status }) {
  if (status === 'healthy') return <span className="badge-green flex items-center gap-1"><CheckCircle size={10} /> Healthy</span>
  if (status === 'degraded') return <span className="badge-yellow flex items-center gap-1"><AlertTriangle size={10} /> Degraded</span>
  return <span className="badge-red flex items-center gap-1"><XCircle size={10} /> Unhealthy</span>
}

export default function Dashboard() {
  const [health, setHealth] = useState(null)
  const [topics, setTopics] = useState([])
  const [loading, setLoading] = useState(true)

  useEffect(() => {
    Promise.all([monitoringApi.health(), kafkaApi.listTopics()])
      .then(([h, t]) => { setHealth(h.data); setTopics(t.data.topics || []) })
      .catch(() => {})
      .finally(() => setLoading(false))
  }, [])

  if (loading) return <div className="text-slate-400 animate-pulse">Loading dashboard...</div>

  return (
    <div className="space-y-6">
      <div>
        <h2 className="text-xl font-bold text-white">System Overview</h2>
        <p className="text-sm text-slate-400 mt-1">Enterprise Kafka + Cassandra Learning Platform</p>
      </div>

      {/* Health */}
      {health && (
        <div className="card">
          <div className="flex items-center justify-between mb-4">
            <h3 className="font-semibold text-white flex items-center gap-2"><Activity size={16} className="text-orange-400" /> System Health</h3>
            <StatusBadge status={health.overall_status} />
          </div>
          <div className="grid grid-cols-2 gap-4">
            {Object.entries(health.components || {}).map(([name, info]) => (
              <div key={name} className="bg-slate-900 rounded-lg p-3">
                <div className="flex items-center justify-between mb-1">
                  <span className="text-sm font-medium text-slate-300 capitalize">{name}</span>
                  <StatusBadge status={info.status} />
                </div>
                <p className="text-xs text-slate-500">Latency: {info.latency_ms}ms</p>
                {info.topic_count !== undefined && <p className="text-xs text-slate-500">Topics: {info.topic_count}</p>}
                {info.keyspace && <p className="text-xs text-slate-500">Keyspace: {info.keyspace}</p>}
              </div>
            ))}
          </div>
        </div>
      )}

      {/* Stats */}
      <div className="grid grid-cols-2 lg:grid-cols-4 gap-4">
        <StatCard title="Kafka Topics" value={topics.length} sub="Active topics" color="orange" icon={Radio} />
        <StatCard title="Total Partitions" value={topics.reduce((s, t) => s + (t.num_partitions || 0), 0)} sub="Across all topics" color="blue" icon={Database} />
        <StatCard title="Kafka Status" value={health?.components?.kafka?.status === 'healthy' ? 'UP' : 'DOWN'} sub={`${health?.components?.kafka?.latency_ms || 0}ms`} color="green" icon={CheckCircle} />
        <StatCard title="Cassandra" value={health?.components?.cassandra?.status === 'healthy' ? 'UP' : 'DOWN'} sub={`${health?.components?.cassandra?.latency_ms || 0}ms`} color="purple" icon={Database} />
      </div>

      {/* Topics table */}
      {topics.length > 0 && (
        <div className="card">
          <h3 className="font-semibold text-white mb-3 flex items-center gap-2"><Radio size={16} className="text-orange-400" /> Kafka Topics</h3>
          <div className="overflow-x-auto">
            <table className="w-full text-sm">
              <thead>
                <tr className="text-slate-500 text-left border-b border-slate-700">
                  <th className="pb-2 pr-4">Topic Name</th>
                  <th className="pb-2 pr-4">Partitions</th>
                  <th className="pb-2">Partition Details</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800">
                {topics.map(t => (
                  <tr key={t.name} className="hover:bg-slate-700/30">
                    <td className="py-2 pr-4 font-mono text-orange-300 text-xs">{t.name}</td>
                    <td className="py-2 pr-4 text-slate-300">{t.num_partitions}</td>
                    <td className="py-2">
                      <div className="flex gap-1 flex-wrap">
                        {(t.partitions || []).map(p => (
                          <span key={p.partition_id} className="badge-blue text-xs">P{p.partition_id} L:{p.leader}</span>
                        ))}
                      </div>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {/* Quick links */}
      <div className="card">
        <h3 className="font-semibold text-white mb-3">Quick Links</h3>
        <div className="grid grid-cols-1 sm:grid-cols-3 gap-3">
          {[
            { href: 'http://localhost:8080', label: '🖥 Kafka UI', sub: 'Visual topic browser' },
            { href: 'http://localhost:8000/api/schema/swagger-ui/', label: '📋 Swagger Docs', sub: 'Interactive API explorer' },
            { href: 'http://localhost:8000/api/schema/redoc/', label: '📖 ReDoc', sub: 'API reference docs' },
          ].map(l => (
            <a key={l.href} href={l.href} target="_blank" rel="noopener noreferrer"
              className="bg-slate-700/50 hover:bg-slate-700 rounded-lg p-3 transition-colors">
              <p className="text-sm font-medium text-slate-200">{l.label}</p>
              <p className="text-xs text-slate-500">{l.sub}</p>
            </a>
          ))}
        </div>
      </div>
    </div>
  )
}
