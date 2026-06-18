import React, { useEffect, useState } from 'react'
import toast from 'react-hot-toast'
import { kafkaApi } from '../api/index.js'
import { RefreshCw, Users, ChevronDown, ChevronUp } from 'lucide-react'

export default function KafkaGroups() {
  const [groups, setGroups] = useState([])
  const [loading, setLoading] = useState(true)
  const [expanded, setExpanded] = useState(null)
  const [detail, setDetail] = useState({})

  const load = () => {
    setLoading(true)
    kafkaApi.listConsumerGroups()
      .then(r => setGroups(r.data.consumer_groups || []))
      .catch(() => toast.error('Failed to load groups'))
      .finally(() => setLoading(false))
  }

  useEffect(() => { load() }, [])

  const expand = async (gid) => {
    if (expanded === gid) { setExpanded(null); return }
    setExpanded(gid)
    if (!detail[gid]) {
      try {
        const r = await kafkaApi.describeConsumerGroup(gid)
        setDetail(d => ({ ...d, [gid]: r.data }))
      } catch { }
    }
  }

  return (
    <div className="space-y-5">
      <div className="flex items-center justify-between">
        <div>
          <h2 className="text-xl font-bold text-white">Consumer Groups</h2>
          <p className="text-sm text-slate-400">Groups of consumers sharing work across topic partitions</p>
        </div>
        <button onClick={load} className="btn-secondary flex items-center gap-2"><RefreshCw size={14} /> Refresh</button>
      </div>

      <div className="card bg-slate-900/50 text-xs text-slate-400 space-y-1">
        <p className="text-slate-300 font-semibold">💡 How Consumer Groups Work</p>
        <p>Each partition is consumed by EXACTLY ONE consumer in a group. Adding consumers scales processing horizontally.</p>
        <p>Multiple groups can each read ALL messages from the same topic independently.</p>
      </div>

      {loading ? <p className="text-slate-400 animate-pulse">Loading...</p> :
        groups.length === 0 ? <div className="card text-center py-8"><p className="text-slate-500">No consumer groups found. Consume some messages first!</p></div> :
          <div className="space-y-2">
            {groups.map(g => (
              <div key={g.group_id} className="card">
                <div className="flex items-center justify-between">
                  <div className="flex items-center gap-3">
                    <button onClick={() => expand(g.group_id)} className="text-slate-400 hover:text-white">
                      {expanded === g.group_id ? <ChevronUp size={16} /> : <ChevronDown size={16} />}
                    </button>
                    <Users size={14} className="text-orange-400" />
                    <span className="font-mono text-sm text-slate-200">{g.group_id}</span>
                    <span className="badge-blue">{g.protocol_type}</span>
                  </div>
                </div>
                {expanded === g.group_id && detail[g.group_id] && (
                  <div className="mt-4 border-t border-slate-700 pt-4 space-y-3">
                    <div className="flex gap-4 text-xs">
                      <span className="text-slate-400">State: <span className="text-green-400">{detail[g.group_id].group?.state}</span></span>
                      <span className="text-slate-400">Members: <span className="text-white">{detail[g.group_id].group?.num_members}</span></span>
                      <span className="text-slate-400">Protocol: <span className="text-slate-300">{detail[g.group_id].group?.protocol}</span></span>
                    </div>
                    {detail[g.group_id].offsets?.length > 0 && (
                      <div>
                        <p className="text-xs text-slate-500 mb-2">Committed Offsets:</p>
                        <table className="w-full text-xs">
                          <thead><tr className="text-slate-500 text-left border-b border-slate-700">
                            <th className="pb-1 pr-4">Topic</th><th className="pb-1 pr-4">Partition</th><th className="pb-1">Offset</th>
                          </tr></thead>
                          <tbody className="divide-y divide-slate-800">
                            {detail[g.group_id].offsets.map((o, i) => (
                              <tr key={i}><td className="py-1 pr-4 font-mono text-orange-300">{o.topic}</td><td className="py-1 pr-4 text-slate-300">P{o.partition}</td><td className="py-1 text-slate-300">{o.committed_offset}</td></tr>
                            ))}
                          </tbody>
                        </table>
                      </div>
                    )}
                  </div>
                )}
              </div>
            ))}
          </div>
      }
    </div>
  )
}
