import React, { useState } from 'react'
import toast from 'react-hot-toast'
import { cassandraApi } from '../api/index.js'
import { BarChart2, Plus, Minus, Search } from 'lucide-react'

export default function CassandraCounters() {
  const [form, setForm] = useState({ page_id: 'homepage', counter_key: 'views', amount: 1 })
  const [result, setResult] = useState(null)
  const [getForm, setGetForm] = useState({ page_id: 'homepage', counter_key: 'views' })
  const [value, setValue] = useState(null)

  const increment = async (amount) => {
    try {
      const r = await cassandraApi.incrementCounter({ ...form, amount })
      setResult(r.data)
      toast.success(`Counter: ${r.data.current_value}`)
    } catch { toast.error('Failed') }
  }

  const get = async () => {
    try {
      const r = await cassandraApi.getCounter(getForm.page_id, getForm.counter_key)
      setValue(r.data)
    } catch { toast.error('Failed') }
  }

  return (
    <div className="space-y-5">
      <div>
        <h2 className="text-xl font-bold text-white">Cassandra Counters</h2>
        <p className="text-sm text-slate-400">Distributed atomic counters — no read-before-write needed</p>
      </div>
      <div className="card bg-slate-900/50 text-xs text-slate-400 space-y-1">
        <p className="text-slate-300 font-semibold">💡 Distributed Counters</p>
        <p>• No race conditions: <code className="text-orange-300">hit_count = hit_count + N</code> is atomic across all replicas</p>
        <p>• Use for: page views, likes, inventory, rate limiting windows</p>
        <p>• No TTL support. Cannot mix with regular columns.</p>
        <p>• Not idempotent — each call truly increments (beware of retries)</p>
      </div>
      <div className="card space-y-4">
        <h3 className="font-semibold text-white flex items-center gap-2"><BarChart2 size={16} className="text-orange-400" /> Increment Counter</h3>
        <div className="grid grid-cols-1 sm:grid-cols-3 gap-4">
          <div><label className="label">Page ID</label><input className="input" value={form.page_id} onChange={e => setForm({ ...form, page_id: e.target.value })} /></div>
          <div><label className="label">Counter Key</label><input className="input" value={form.counter_key} onChange={e => setForm({ ...form, counter_key: e.target.value })} /></div>
          <div><label className="label">Amount</label><input type="number" className="input" value={form.amount} onChange={e => setForm({ ...form, amount: +e.target.value })} /></div>
        </div>
        <div className="flex gap-2">
          <button onClick={() => increment(form.amount)} className="btn-primary flex items-center gap-2"><Plus size={14} /> Increment</button>
          <button onClick={() => increment(-Math.abs(form.amount))} className="btn-secondary flex items-center gap-2"><Minus size={14} /> Decrement</button>
        </div>
        {result && (
          <div className="bg-slate-900 rounded-lg p-4 text-center">
            <p className="text-slate-400 text-xs">{result.page_id} / {result.counter_key}</p>
            <p className="text-4xl font-bold text-orange-400 mt-1">{result.current_value}</p>
            <p className="text-slate-500 text-xs mt-1">current value</p>
          </div>
        )}
      </div>
      <div className="card space-y-3">
        <h3 className="font-semibold text-white flex items-center gap-2"><Search size={16} className="text-orange-400" /> Get Counter</h3>
        <div className="flex gap-3 flex-wrap">
          <input className="input max-w-xs" value={getForm.page_id} onChange={e => setGetForm({ ...getForm, page_id: e.target.value })} placeholder="page_id" />
          <input className="input max-w-xs" value={getForm.counter_key} onChange={e => setGetForm({ ...getForm, counter_key: e.target.value })} placeholder="counter_key" />
          <button onClick={get} className="btn-primary">Get</button>
        </div>
        {value !== null && (
          <div className="bg-slate-900 rounded-lg p-3 text-xs">
            <span className="text-slate-400">{value.page_id}/{value.counter_key}: </span>
            <span className="text-orange-400 font-bold text-xl">{value.value}</span>
          </div>
        )}
      </div>
    </div>
  )
}
