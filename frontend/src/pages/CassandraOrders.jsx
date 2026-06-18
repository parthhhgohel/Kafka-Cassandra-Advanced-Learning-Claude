import React, { useEffect, useState } from 'react'
import toast from 'react-hot-toast'
import { cassandraApi } from '../api/index.js'
import { Plus, Trash2, RefreshCw, Shield, Layers } from 'lucide-react'

const STATUS_COLORS = { pending: 'badge-yellow', confirmed: 'badge-blue', processing: 'badge-blue', shipped: 'badge-green', delivered: 'badge-green', cancelled: 'badge-red' }

export default function CassandraOrders() {
  const [orders, setOrders] = useState([])
  const [loading, setLoading] = useState(true)
  const [tab, setTab] = useState('list') // list | create | byuser | batch | lwt
  const [form, setForm] = useState({ user_id: 'user_123', product_name: 'MacBook Pro', quantity: 1, price: 1999.99, ttl_seconds: '' })
  const [userSearch, setUserSearch] = useState('user_123')
  const [userOrders, setUserOrders] = useState([])
  const [batchCount, setBatchCount] = useState(5)
  const [lwt, setLwt] = useState({ order_id: '', expected_status: 'pending', new_status: 'confirmed' })
  const [lwtResult, setLwtResult] = useState(null)

  const load = () => {
    setLoading(true)
    cassandraApi.listOrders(50).then(r => setOrders(r.data.orders || [])).catch(() => toast.error('Failed')).finally(() => setLoading(false))
  }
  useEffect(() => { load() }, [])

  const create = async () => {
    try {
      const r = await cassandraApi.createOrder({ ...form, price: +form.price, quantity: +form.quantity, ttl_seconds: form.ttl_seconds ? +form.ttl_seconds : undefined })
      toast.success(`Order created: ${r.data.order_id.slice(0, 8)}...`)
      load(); setTab('list')
    } catch (e) { toast.error(e.response?.data?.error || 'Failed') }
  }

  const deleteOrder = async (id) => {
    await cassandraApi.deleteOrder(id)
    toast.success('Deleted'); load()
  }

  const searchByUser = async () => {
    const r = await cassandraApi.getOrdersByUser(userSearch)
    setUserOrders(r.data.orders || [])
    toast.success(`Found ${r.data.count} orders`)
  }

  const createBatch = async () => {
    const msgs = Array.from({ length: batchCount }, (_, i) => ({
      user_id: `user_${(i % 5) + 1}`,
      product_name: ['Laptop', 'Phone', 'Tablet', 'Monitor', 'Keyboard'][i % 5],
      quantity: (i % 3) + 1,
      price: Math.round(Math.random() * 1000 + 50),
    }))
    try {
      const r = await cassandraApi.batchOrders({ orders: msgs })
      toast.success(`Batch created ${r.data.created} orders`); load(); setTab('list')
    } catch (e) { toast.error('Batch failed') }
  }

  const runLWT = async () => {
    if (!lwt.order_id) return toast.error('Enter order_id')
    try {
      const r = await cassandraApi.updateOrderLWT(lwt.order_id, { expected_status: lwt.expected_status, new_status: lwt.new_status })
      setLwtResult(r.data)
      if (r.data.applied) toast.success('LWT applied!'); else toast.error('LWT rejected - condition not met')
    } catch (e) { toast.error('LWT failed') }
  }

  return (
    <div className="space-y-5">
      <div>
        <h2 className="text-xl font-bold text-white">Cassandra Orders</h2>
        <p className="text-sm text-slate-400">CRUD, denormalization, batch, TTL, and Lightweight Transactions</p>
      </div>

      <div className="flex gap-2 border-b border-slate-700 pb-1 flex-wrap">
        {[['list','List Orders'], ['create','Create'], ['byuser','By User'], ['batch','Batch Insert'], ['lwt','LWT / CAS']].map(([id, label]) => (
          <button key={id} onClick={() => setTab(id)}
            className={`px-3 py-1.5 text-sm rounded-t-lg transition-colors ${tab === id ? 'bg-orange-500/20 text-orange-400 border-b-2 border-orange-500' : 'text-slate-400 hover:text-slate-200'}`}>{label}</button>
        ))}
      </div>

      {tab === 'list' && (
        <div className="space-y-3">
          <div className="flex justify-between">
            <p className="text-xs text-yellow-400">⚠️ Full table scan (anti-pattern demo) — never do this in production without partition key</p>
            <button onClick={load} className="btn-secondary flex items-center gap-2 text-xs"><RefreshCw size={12} /> Refresh</button>
          </div>
          {loading ? <p className="text-slate-400 animate-pulse">Loading...</p> :
            orders.length === 0 ? <div className="card text-center py-8 text-slate-500">No orders yet. Create one!</div> :
              <div className="overflow-x-auto"><table className="w-full text-xs">
                <thead><tr className="text-slate-500 text-left border-b border-slate-700">
                  <th className="pb-2 pr-3">Order ID</th><th className="pb-2 pr-3">User</th><th className="pb-2 pr-3">Product</th><th className="pb-2 pr-3">Price</th><th className="pb-2 pr-3">Status</th><th className="pb-2"></th>
                </tr></thead>
                <tbody className="divide-y divide-slate-800">
                  {orders.map(o => (
                    <tr key={o.order_id} className="hover:bg-slate-700/30">
                      <td className="py-2 pr-3 font-mono text-slate-400">{o.order_id?.slice(0, 8)}...</td>
                      <td className="py-2 pr-3 text-blue-300">{o.user_id}</td>
                      <td className="py-2 pr-3 text-slate-200">{o.product_name}</td>
                      <td className="py-2 pr-3 text-green-400">${o.price}</td>
                      <td className="py-2 pr-3"><span className={STATUS_COLORS[o.status] || 'badge-blue'}>{o.status}</span></td>
                      <td className="py-2"><button onClick={() => deleteOrder(o.order_id)} className="text-slate-500 hover:text-red-400 p-1"><Trash2 size={12} /></button></td>
                    </tr>
                  ))}
                </tbody>
              </table></div>
          }
        </div>
      )}

      {tab === 'create' && (
        <div className="card space-y-4">
          <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
            <div><label className="label">User ID</label><input className="input" value={form.user_id} onChange={e => setForm({ ...form, user_id: e.target.value })} /></div>
            <div><label className="label">Product Name</label><input className="input" value={form.product_name} onChange={e => setForm({ ...form, product_name: e.target.value })} /></div>
            <div><label className="label">Quantity</label><input type="number" className="input" min={1} value={form.quantity} onChange={e => setForm({ ...form, quantity: e.target.value })} /></div>
            <div><label className="label">Price</label><input type="number" className="input" step="0.01" value={form.price} onChange={e => setForm({ ...form, price: e.target.value })} /></div>
            <div><label className="label">TTL Seconds <span className="text-slate-500">(optional — auto-delete)</span></label>
              <input type="number" className="input" placeholder="e.g. 3600 = expires in 1 hour" value={form.ttl_seconds} onChange={e => setForm({ ...form, ttl_seconds: e.target.value })} />
              <p className="text-xs text-slate-500 mt-1">Leave blank for permanent storage</p></div>
          </div>
          <button onClick={create} className="btn-primary flex items-center gap-2"><Plus size={14} /> Create Order</button>
        </div>
      )}

      {tab === 'byuser' && (
        <div className="card space-y-4">
          <p className="text-xs text-slate-400">Queries the <code className="text-orange-300">orders_by_user</code> table — efficient partition key lookup, newest first.</p>
          <div className="flex gap-3">
            <input className="input" placeholder="User ID" value={userSearch} onChange={e => setUserSearch(e.target.value)} />
            <button onClick={searchByUser} className="btn-primary whitespace-nowrap">Search</button>
          </div>
          {userOrders.length > 0 && (
            <div className="overflow-x-auto"><table className="w-full text-xs">
              <thead><tr className="text-slate-500 border-b border-slate-700 text-left">
                <th className="pb-2 pr-3">Order ID</th><th className="pb-2 pr-3">Product</th><th className="pb-2 pr-3">Price</th><th className="pb-2 pr-3">Status</th><th className="pb-2">Created</th>
              </tr></thead>
              <tbody className="divide-y divide-slate-800">
                {userOrders.map(o => (
                  <tr key={o.order_id}><td className="py-2 pr-3 font-mono text-slate-400">{o.order_id?.slice(0,8)}...</td><td className="py-2 pr-3">{o.product_name}</td><td className="py-2 pr-3 text-green-400">${o.price}</td><td className="py-2 pr-3"><span className={STATUS_COLORS[o.status] || 'badge-blue'}>{o.status}</span></td><td className="py-2 text-slate-500">{new Date(o.created_at).toLocaleString()}</td></tr>
                ))}
              </tbody>
            </table></div>
          )}
        </div>
      )}

      {tab === 'batch' && (
        <div className="card space-y-4">
          <p className="text-xs text-slate-400">Uses Cassandra <strong className="text-white">LOGGED BATCH</strong> — atomic (all or nothing). Great for maintaining consistency across rows.</p>
          <div className="flex items-center gap-4">
            <div><label className="label">Number of orders to create</label>
              <input type="number" className="input w-32" min={1} max={50} value={batchCount} onChange={e => setBatchCount(+e.target.value)} /></div>
            <button onClick={createBatch} className="btn-primary flex items-center gap-2 mt-5"><Layers size={14} /> Create Batch</button>
          </div>
          <div className="bg-slate-900 rounded-lg p-3 text-xs text-slate-400">
            <p className="text-slate-300 font-semibold mb-1">LOGGED BATCH (atomic):</p>
            <p>• Cassandra writes to batch log on a replica first</p>
            <p>• If coordinator crashes mid-batch, the log replays it</p>
            <p>• Either ALL orders created, or NONE</p>
            <p className="text-yellow-400 mt-1">⚠️ Batches in Cassandra are for atomicity, NOT performance. Each partition goes to a different node anyway.</p>
          </div>
        </div>
      )}

      {tab === 'lwt' && (
        <div className="card space-y-4">
          <div className="flex items-center gap-2 text-orange-400"><Shield size={16} /><h3 className="font-semibold">Lightweight Transaction (Compare-And-Set)</h3></div>
          <p className="text-xs text-slate-400">Update order status ONLY IF current status matches expected. Prevents race conditions.</p>
          <div className="grid grid-cols-1 sm:grid-cols-3 gap-4">
            <div><label className="label">Order ID</label><input className="input font-mono text-xs" placeholder="Paste an order_id from the list" value={lwt.order_id} onChange={e => setLwt({ ...lwt, order_id: e.target.value })} /></div>
            <div><label className="label">Expected Status (IF)</label>
              <select className="input" value={lwt.expected_status} onChange={e => setLwt({ ...lwt, expected_status: e.target.value })}>
                {['pending','confirmed','processing','shipped','delivered','cancelled'].map(s => <option key={s}>{s}</option>)}
              </select></div>
            <div><label className="label">New Status (SET)</label>
              <select className="input" value={lwt.new_status} onChange={e => setLwt({ ...lwt, new_status: e.target.value })}>
                {['pending','confirmed','processing','shipped','delivered','cancelled'].map(s => <option key={s}>{s}</option>)}
              </select></div>
          </div>
          <button onClick={runLWT} className="btn-primary flex items-center gap-2"><Shield size={14} /> Run LWT</button>
          {lwtResult && (
            <div className={`rounded-lg p-3 text-sm ${lwtResult.applied ? 'bg-green-900/30 border border-green-700' : 'bg-red-900/30 border border-red-700'}`}>
              <p className={lwtResult.applied ? 'text-green-300' : 'text-red-300'}>{lwtResult.message}</p>
              <pre className="text-xs mt-2 text-slate-300">{JSON.stringify(lwtResult, null, 2)}</pre>
            </div>
          )}
        </div>
      )}
    </div>
  )
}
