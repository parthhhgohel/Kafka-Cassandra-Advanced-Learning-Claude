import React, { useState } from 'react'
import toast from 'react-hot-toast'
import { cassandraApi } from '../api/index.js'
import { Clock, Search } from 'lucide-react'

export default function CassandraSessions() {
  const [form, setForm] = useState({ user_id: 'user_abc', ip_address: '192.168.1.1', user_agent: 'Mozilla/5.0', ttl_seconds: 120, data: '{"theme":"dark","lang":"en"}' })
  const [created, setCreated] = useState(null)
  const [lookupId, setLookupId] = useState('')
  const [found, setFound] = useState(null)
  const [notFound, setNotFound] = useState(false)

  const create = async () => {
    try {
      let data = {}
      try { data = JSON.parse(form.data) } catch { }
      const r = await cassandraApi.createSession({ ...form, ttl_seconds: +form.ttl_seconds, data })
      setCreated(r.data)
      toast.success(`Session created! Expires in ${form.ttl_seconds}s`)
    } catch (e) { toast.error(e.response?.data?.error || 'Failed') }
  }

  const lookup = async () => {
    if (!lookupId) return
    setFound(null); setNotFound(false)
    try {
      const r = await cassandraApi.getSession(lookupId)
      setFound(r.data)
    } catch { setNotFound(true) }
  }

  return (
    <div className="space-y-5">
      <div>
        <h2 className="text-xl font-bold text-white">Sessions with TTL</h2>
        <p className="text-sm text-slate-400">Cassandra's Time To Live — rows auto-expire without cron jobs</p>
      </div>

      <div className="card bg-slate-900/50 text-xs text-slate-400 space-y-1">
        <p className="text-slate-300 font-semibold">💡 How TTL Works</p>
        <p>• Each cell gets an expiry: <code className="text-orange-300">insert_time + ttl_seconds</code></p>
        <p>• On read: if expired → returns null (row is "gone")</p>
        <p>• Compaction physically removes expired cells from disk</p>
        <p>• Use cases: sessions, OTPs, rate limits, cache entries, reservation holds</p>
      </div>

      <div className="card space-y-4">
        <h3 className="font-semibold text-white flex items-center gap-2"><Clock size={16} className="text-orange-400" /> Create Session (with TTL)</h3>
        <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
          <div><label className="label">User ID</label><input className="input" value={form.user_id} onChange={e => setForm({ ...form, user_id: e.target.value })} /></div>
          <div><label className="label">IP Address</label><input className="input" value={form.ip_address} onChange={e => setForm({ ...form, ip_address: e.target.value })} /></div>
          <div>
            <label className="label">TTL (seconds)</label>
            <input type="number" className="input" min={60} max={86400} value={form.ttl_seconds} onChange={e => setForm({ ...form, ttl_seconds: e.target.value })} />
            <p className="text-xs text-slate-500 mt-1">Session auto-deletes after this many seconds</p>
          </div>
          <div><label className="label">Session Data (JSON)</label><input className="input font-mono text-xs" value={form.data} onChange={e => setForm({ ...form, data: e.target.value })} /></div>
        </div>
        <button onClick={create} className="btn-primary">Create Session</button>
        {created && (
          <div className="bg-green-900/20 border border-green-700 rounded-lg p-3 text-xs space-y-1">
            <p className="text-green-300 font-semibold">✅ Session created!</p>
            <p className="text-slate-400">ID: <span className="font-mono text-white">{created.session_id}</span></p>
            <p className="text-slate-400">Expires in: <span className="text-orange-300">{created.ttl_seconds} seconds</span></p>
            <p className="text-slate-500">Try looking it up now, then wait and try again — it will disappear!</p>
            <button onClick={() => setLookupId(created.session_id)} className="text-blue-400 underline mt-1">Use this ID →</button>
          </div>
        )}
      </div>

      <div className="card space-y-4">
        <h3 className="font-semibold text-white flex items-center gap-2"><Search size={16} className="text-orange-400" /> Lookup Session</h3>
        <div className="flex gap-3">
          <input className="input font-mono text-xs" placeholder="Session UUID" value={lookupId} onChange={e => setLookupId(e.target.value)} />
          <button onClick={lookup} className="btn-primary whitespace-nowrap">Lookup</button>
        </div>
        {found && (
          <div className="bg-slate-900 rounded-lg p-3 text-xs">
            <p className="text-green-300 mb-2">✅ Session found (not expired yet)</p>
            <pre className="text-slate-300">{JSON.stringify(found, null, 2)}</pre>
          </div>
        )}
        {notFound && (
          <div className="bg-red-900/20 border border-red-700 rounded-lg p-3 text-xs">
            <p className="text-red-300">❌ Session not found — either invalid ID or TTL has expired!</p>
            <p className="text-slate-400 mt-1">This is Cassandra TTL in action — the row auto-deleted itself.</p>
          </div>
        )}
      </div>
    </div>
  )
}
