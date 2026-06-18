import React, { useEffect, useState } from 'react'
import toast from 'react-hot-toast'
import { kafkaApi } from '../api/index.js'
import { Download, SkipBack, SkipForward } from 'lucide-react'

export default function KafkaConsumer() {
  const [topics, setTopics] = useState([])
  const [form, setForm] = useState({ topic: '', group_id: 'api-consumer-group', max_messages: 20, auto_offset_reset: 'earliest', timeout_seconds: 5 })
  const [messages, setMessages] = useState([])
  const [partitionInfo, setPartitionInfo] = useState([])
  const [loading, setLoading] = useState(false)
  const [seekForm, setSeekForm] = useState({ topic: '', partition: 0, offset: 0, group_id: 'api-consumer-group' })

  useEffect(() => { kafkaApi.listTopics().then(r => setTopics(r.data.topics || [])) }, [])

  const consume = async () => {
    if (!form.topic) return toast.error('Select a topic')
    setLoading(true)
    try {
      const r = await kafkaApi.consume(form)
      setMessages(r.data.messages || [])
      setPartitionInfo(r.data.partition_info || [])
      toast.success(`Fetched ${r.data.messages_fetched} messages`)
    } catch (e) { toast.error(e.response?.data?.error || 'Consume failed') }
    finally { setLoading(false) }
  }

  const seek = async () => {
    if (!seekForm.topic) return toast.error('Select a topic')
    try {
      await kafkaApi.seekOffset(seekForm)
      toast.success(`Seeked to offset ${seekForm.offset} in partition ${seekForm.partition}`)
    } catch (e) { toast.error(e.response?.data?.error || 'Seek failed') }
  }

  return (
    <div className="space-y-5">
      <div>
        <h2 className="text-xl font-bold text-white">Kafka Consumer</h2>
        <p className="text-sm text-slate-400">Poll messages from topics. Experiment with offsets and consumer groups.</p>
      </div>

      <div className="card">
        <h3 className="font-semibold text-white mb-4">Poll Messages</h3>
        <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-4 mb-4">
          <div>
            <label className="label">Topic</label>
            <select className="input" value={form.topic} onChange={e => setForm({ ...form, topic: e.target.value })}>
              <option value="">Select a topic...</option>
              {topics.map(t => <option key={t.name} value={t.name}>{t.name}</option>)}
            </select>
          </div>
          <div>
            <label className="label">Consumer Group ID</label>
            <input className="input" value={form.group_id} onChange={e => setForm({ ...form, group_id: e.target.value })} />
            <p className="text-xs text-slate-500 mt-1">Same group = shared partitions; different = independent reads</p>
          </div>
          <div>
            <label className="label">Max Messages</label>
            <input type="number" className="input" min={1} max={500} value={form.max_messages} onChange={e => setForm({ ...form, max_messages: +e.target.value })} />
          </div>
          <div>
            <label className="label">Auto Offset Reset</label>
            <select className="input" value={form.auto_offset_reset} onChange={e => setForm({ ...form, auto_offset_reset: e.target.value })}>
              <option value="earliest">earliest (from beginning)</option>
              <option value="latest">latest (new messages only)</option>
            </select>
          </div>
          <div>
            <label className="label">Timeout (seconds)</label>
            <input type="number" className="input" min={1} max={30} value={form.timeout_seconds} onChange={e => setForm({ ...form, timeout_seconds: +e.target.value })} />
          </div>
        </div>
        <button onClick={consume} disabled={loading} className="btn-primary flex items-center gap-2">
          <Download size={14} />{loading ? 'Polling...' : 'Poll Messages'}
        </button>
      </div>

      {/* Partition info */}
      {partitionInfo.length > 0 && (
        <div className="card">
          <h3 className="font-semibold text-white mb-3">Partition Status</h3>
          <div className="overflow-x-auto">
            <table className="w-full text-xs">
              <thead>
                <tr className="text-slate-500 text-left border-b border-slate-700">
                  <th className="pb-2 pr-4">Partition</th>
                  <th className="pb-2 pr-4">Begin</th>
                  <th className="pb-2 pr-4">Current</th>
                  <th className="pb-2 pr-4">End</th>
                  <th className="pb-2">Lag</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800">
                {partitionInfo.map(p => (
                  <tr key={`${p.topic}-${p.partition}`}>
                    <td className="py-1.5 pr-4 text-slate-300">P{p.partition}</td>
                    <td className="py-1.5 pr-4 text-slate-400">{p.beginning_offset}</td>
                    <td className="py-1.5 pr-4 text-orange-300">{p.current_offset}</td>
                    <td className="py-1.5 pr-4 text-slate-400">{p.end_offset}</td>
                    <td className="py-1.5">
                      <span className={p.lag === 0 ? 'badge-green' : 'badge-yellow'}>{p.lag}</span>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {/* Messages */}
      {messages.length > 0 && (
        <div className="card">
          <h3 className="font-semibold text-white mb-3">Messages ({messages.length})</h3>
          <div className="space-y-2 max-h-96 overflow-y-auto">
            {messages.map((msg, i) => (
              <div key={i} className="bg-slate-900 rounded-lg p-3 text-xs">
                <div className="flex gap-3 text-slate-500 mb-2 flex-wrap">
                  <span className="text-orange-300">P{msg.partition}</span>
                  <span>@offset {msg.offset}</span>
                  {msg.key && <span className="text-blue-300">key: {JSON.stringify(msg.key)}</span>}
                  <span className="ml-auto">{new Date(msg.timestamp).toLocaleTimeString()}</span>
                </div>
                <pre className="text-slate-300 overflow-auto whitespace-pre-wrap break-all">
                  {JSON.stringify(msg.value, null, 2)}
                </pre>
              </div>
            ))}
          </div>
        </div>
      )}

      {/* Seek */}
      <div className="card">
        <h3 className="font-semibold text-white mb-4 flex items-center gap-2"><SkipBack size={16} className="text-orange-400" /> Seek to Offset</h3>
        <p className="text-xs text-slate-500 mb-4">Reposition a consumer group to read from any specific offset. Great for replaying events.</p>
        <div className="grid grid-cols-2 sm:grid-cols-4 gap-4 mb-4">
          <div>
            <label className="label">Topic</label>
            <select className="input" value={seekForm.topic} onChange={e => setSeekForm({ ...seekForm, topic: e.target.value })}>
              <option value="">Select...</option>
              {topics.map(t => <option key={t.name} value={t.name}>{t.name}</option>)}
            </select>
          </div>
          <div>
            <label className="label">Partition</label>
            <input type="number" className="input" min={0} value={seekForm.partition} onChange={e => setSeekForm({ ...seekForm, partition: +e.target.value })} />
          </div>
          <div>
            <label className="label">Offset</label>
            <input type="number" className="input" min={0} value={seekForm.offset} onChange={e => setSeekForm({ ...seekForm, offset: +e.target.value })} />
          </div>
          <div>
            <label className="label">Group ID</label>
            <input className="input" value={seekForm.group_id} onChange={e => setSeekForm({ ...seekForm, group_id: e.target.value })} />
          </div>
        </div>
        <button onClick={seek} className="btn-secondary flex items-center gap-2"><SkipForward size={14} /> Seek</button>
      </div>
    </div>
  )
}
