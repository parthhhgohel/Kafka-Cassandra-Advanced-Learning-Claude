import React, { useEffect, useState } from 'react'
import toast from 'react-hot-toast'
import { kafkaApi } from '../api/index.js'
import { Send, Zap, Layers } from 'lucide-react'

export default function KafkaProducer() {
  const [topics, setTopics] = useState([])
  const [mode, setMode] = useState('single') // single | batch | async
  const [result, setResult] = useState(null)
  const [loading, setLoading] = useState(false)

  const [single, setSingle] = useState({ topic: '', payload: '{"event": "user_signup", "user_id": "u_123", "email": "test@example.com"}', key: '', partition: '' })
  const [batch, setBatch] = useState({ topic: '', messages: '[{"user_id":"u1","action":"click"},{"user_id":"u2","action":"purchase"}]', key_field: 'user_id' })

  useEffect(() => {
    kafkaApi.listTopics().then(r => setTopics(r.data.topics || []))
  }, [])

  const sendSingle = async () => {
    try { JSON.parse(single.payload) } catch { return toast.error('Payload must be valid JSON') }
    setLoading(true); setResult(null)
    try {
      const r = await kafkaApi.produce({ topic: single.topic, payload: JSON.parse(single.payload), key: single.key || undefined, partition: single.partition !== '' ? +single.partition : undefined })
      setResult(r.data); toast.success(`Message sent to partition ${r.data.result?.partition} @ offset ${r.data.result?.offset}`)
    } catch (e) { toast.error(e.response?.data?.error || 'Send failed') }
    finally { setLoading(false) }
  }

  const sendBatch = async () => {
    let messages
    try { messages = JSON.parse(batch.messages) } catch { return toast.error('Messages must be valid JSON array') }
    setLoading(true); setResult(null)
    try {
      const r = await kafkaApi.produceBatch({ topic: batch.topic, messages, key_field: batch.key_field || undefined })
      setResult(r.data); toast.success(`Batch sent: ${r.data.successful}/${r.data.total} succeeded`)
    } catch (e) { toast.error(e.response?.data?.error || 'Batch failed') }
    finally { setLoading(false) }
  }

  const sendAsync = async () => {
    try { JSON.parse(single.payload) } catch { return toast.error('Payload must be valid JSON') }
    setLoading(true); setResult(null)
    try {
      const r = await kafkaApi.produceAsync({ topic: single.topic, payload: JSON.parse(single.payload), key: single.key || undefined })
      setResult(r.data); toast.success('Message queued (async/fire-and-forget)')
    } catch (e) { toast.error(e.response?.data?.error || 'Async send failed') }
    finally { setLoading(false) }
  }

  return (
    <div className="space-y-5">
      <div>
        <h2 className="text-xl font-bold text-white">Kafka Producer</h2>
        <p className="text-sm text-slate-400">Send messages to Kafka topics. Experiment with partitioning and delivery modes.</p>
      </div>

      {/* Mode tabs */}
      <div className="flex gap-2 border-b border-slate-700 pb-1">
        {[['single', 'Single Message', Send], ['batch', 'Batch Messages', Layers], ['async', 'Async (Fire & Forget)', Zap]].map(([id, label, Icon]) => (
          <button key={id} onClick={() => setMode(id)}
            className={`flex items-center gap-2 px-3 py-2 text-sm rounded-t-lg transition-colors ${mode === id ? 'bg-orange-500/20 text-orange-400 border-b-2 border-orange-500' : 'text-slate-400 hover:text-slate-200'}`}>
            <Icon size={14} />{label}
          </button>
        ))}
      </div>

      <div className="card">
        {(mode === 'single' || mode === 'async') && (
          <div className="space-y-4">
            <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
              <div>
                <label className="label">Topic</label>
                <select className="input" value={single.topic} onChange={e => setSingle({ ...single, topic: e.target.value })}>
                  <option value="">Select a topic...</option>
                  {topics.map(t => <option key={t.name} value={t.name}>{t.name}</option>)}
                </select>
              </div>
              <div>
                <label className="label">Message Key <span className="text-slate-500">(optional)</span></label>
                <input className="input" placeholder="e.g. user_123 → routes to same partition" value={single.key} onChange={e => setSingle({ ...single, key: e.target.value })} />
              </div>
              {mode === 'single' && (
                <div>
                  <label className="label">Partition <span className="text-slate-500">(optional)</span></label>
                  <input type="number" className="input" placeholder="Leave blank for auto" value={single.partition} onChange={e => setSingle({ ...single, partition: e.target.value })} min={0} />
                </div>
              )}
            </div>
            <div>
              <label className="label">Payload (JSON)</label>
              <textarea className="input font-mono text-xs" rows={5} value={single.payload} onChange={e => setSingle({ ...single, payload: e.target.value })} />
            </div>
            <div className="flex items-center gap-3">
              <button onClick={mode === 'async' ? sendAsync : sendSingle} disabled={loading || !single.topic} className="btn-primary flex items-center gap-2">
                <Send size={14} />{loading ? 'Sending...' : mode === 'async' ? 'Send Async' : 'Send Message'}
              </button>
              {mode === 'async' && <p className="text-xs text-slate-500">Returns immediately; delivery confirmed via callback</p>}
            </div>
          </div>
        )}

        {mode === 'batch' && (
          <div className="space-y-4">
            <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
              <div>
                <label className="label">Topic</label>
                <select className="input" value={batch.topic} onChange={e => setBatch({ ...batch, topic: e.target.value })}>
                  <option value="">Select a topic...</option>
                  {topics.map(t => <option key={t.name} value={t.name}>{t.name}</option>)}
                </select>
              </div>
              <div>
                <label className="label">Key Field <span className="text-slate-500">(optional)</span></label>
                <input className="input" placeholder="e.g. user_id" value={batch.key_field} onChange={e => setBatch({ ...batch, key_field: e.target.value })} />
                <p className="text-xs text-slate-500 mt-1">Extract this field from each msg as partition key</p>
              </div>
            </div>
            <div>
              <label className="label">Messages (JSON Array)</label>
              <textarea className="input font-mono text-xs" rows={6} value={batch.messages} onChange={e => setBatch({ ...batch, messages: e.target.value })} />
            </div>
            <button onClick={sendBatch} disabled={loading || !batch.topic} className="btn-primary flex items-center gap-2">
              <Layers size={14} />{loading ? 'Sending batch...' : 'Send Batch'}
            </button>
          </div>
        )}
      </div>

      {result && (
        <div className="card border-green-500/30">
          <h3 className="font-semibold text-green-400 mb-3">✅ Result</h3>
          <pre className="text-xs text-slate-300 overflow-auto bg-slate-900 p-3 rounded-lg">
            {JSON.stringify(result, null, 2)}
          </pre>
        </div>
      )}

      {/* Explanation */}
      <div className="card bg-slate-900/50 text-xs space-y-2 text-slate-400">
        <p className="text-slate-300 font-semibold">💡 How Partitioning Works</p>
        <p>• <span className="text-orange-300">No key</span>: messages distributed round-robin → balanced load</p>
        <p>• <span className="text-orange-300">With key</span>: hash(key) % partitions → same key always → same partition → ORDER guarantee</p>
        <p>• <span className="text-orange-300">Explicit partition</span>: overrides both (bypasses key hashing)</p>
        <p className="text-slate-300 font-semibold pt-2">💡 Delivery Guarantees</p>
        <p>• <span className="text-orange-300">Single (sync)</span>: waits for broker ack — at-least-once</p>
        <p>• <span className="text-orange-300">Async</span>: fire-and-forget → highest throughput, no immediate confirmation</p>
        <p>• <span className="text-orange-300">Batch</span>: multiple messages in one API call, auto-batched by Kafka client buffer</p>
      </div>
    </div>
  )
}
