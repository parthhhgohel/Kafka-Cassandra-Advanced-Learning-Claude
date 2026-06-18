import React, { useState } from 'react'
import { Toaster } from 'react-hot-toast'
import {
  LayoutDashboard, Radio, Database, Activity,
  ChevronRight, BookOpen, Send, Download,
  Users, Clock, FileText, BarChart2, Terminal, Menu, X
} from 'lucide-react'

import Dashboard from './pages/Dashboard.jsx'
import KafkaTopics from './pages/KafkaTopics.jsx'
import KafkaProducer from './pages/KafkaProducer.jsx'
import KafkaConsumer from './pages/KafkaConsumer.jsx'
import KafkaGroups from './pages/KafkaGroups.jsx'
import CassandraOrders from './pages/CassandraOrders.jsx'
import CassandraSessions from './pages/CassandraSessions.jsx'
import CassandraAudit from './pages/CassandraAudit.jsx'
import CassandraCounters from './pages/CassandraCounters.jsx'
import CassandraCQL from './pages/CassandraCQL.jsx'
import MonitoringPage from './pages/Monitoring.jsx'
import ConceptsPage from './pages/Concepts.jsx'

const NAV = [
  { id: 'dashboard', label: 'Dashboard', icon: LayoutDashboard, section: null },
  { id: 'concepts', label: 'Learn Concepts', icon: BookOpen, section: null },
  { section: 'KAFKA', id: null },
  { id: 'kafka-topics', label: 'Topics', icon: Radio, section: 'kafka' },
  { id: 'kafka-producer', label: 'Producer', icon: Send, section: 'kafka' },
  { id: 'kafka-consumer', label: 'Consumer', icon: Download, section: 'kafka' },
  { id: 'kafka-groups', label: 'Consumer Groups', icon: Users, section: 'kafka' },
  { section: 'CASSANDRA', id: null },
  { id: 'cassandra-orders', label: 'Orders CRUD', icon: Database, section: 'cassandra' },
  { id: 'cassandra-sessions', label: 'Sessions (TTL)', icon: Clock, section: 'cassandra' },
  { id: 'cassandra-audit', label: 'Audit Log', icon: FileText, section: 'cassandra' },
  { id: 'cassandra-counters', label: 'Counters', icon: BarChart2, section: 'cassandra' },
  { id: 'cassandra-cql', label: 'Raw CQL', icon: Terminal, section: 'cassandra' },
  { section: 'MONITORING', id: null },
  { id: 'monitoring', label: 'Health & Metrics', icon: Activity, section: 'monitoring' },
]

const PAGES = {
  dashboard: Dashboard,
  concepts: ConceptsPage,
  'kafka-topics': KafkaTopics,
  'kafka-producer': KafkaProducer,
  'kafka-consumer': KafkaConsumer,
  'kafka-groups': KafkaGroups,
  'cassandra-orders': CassandraOrders,
  'cassandra-sessions': CassandraSessions,
  'cassandra-audit': CassandraAudit,
  'cassandra-counters': CassandraCounters,
  'cassandra-cql': CassandraCQL,
  monitoring: MonitoringPage,
}

export default function App() {
  const [page, setPage] = useState('dashboard')
  const [sidebarOpen, setSidebarOpen] = useState(false)
  const PageComponent = PAGES[page] || Dashboard

  return (
    <div className="flex h-screen bg-slate-950 overflow-hidden">
      <Toaster position="top-right" toastOptions={{
        style: { background: '#1e293b', color: '#e2e8f0', border: '1px solid #334155' }
      }} />

      {/* Sidebar */}
      <aside className={`
        fixed inset-y-0 left-0 z-50 w-60 bg-slate-900 border-r border-slate-800 flex flex-col
        transform transition-transform duration-200
        ${sidebarOpen ? 'translate-x-0' : '-translate-x-full'}
        lg:relative lg:translate-x-0
      `}>
        {/* Logo */}
        <div className="p-4 border-b border-slate-800 flex items-center justify-between">
          <div>
            <h1 className="text-lg font-bold text-white">⚡ KafCass</h1>
            <p className="text-xs text-slate-500">Enterprise Learning Platform</p>
          </div>
          <button onClick={() => setSidebarOpen(false)} className="lg:hidden text-slate-400 hover:text-white">
            <X size={18} />
          </button>
        </div>

        {/* Nav */}
        <nav className="flex-1 overflow-y-auto p-2 space-y-0.5">
          {NAV.map((item, i) => {
            if (item.section && !item.id) {
              return (
                <div key={i} className="pt-4 pb-1 px-3">
                  <span className="text-xs font-semibold text-slate-500 tracking-wider">{item.section}</span>
                </div>
              )
            }
            const Icon = item.icon
            const active = page === item.id
            return (
              <button
                key={item.id}
                onClick={() => { setPage(item.id); setSidebarOpen(false) }}
                className={`w-full flex items-center gap-3 px-3 py-2 rounded-lg text-sm transition-colors ${
                  active
                    ? 'bg-orange-500/20 text-orange-400 font-medium'
                    : 'text-slate-400 hover:bg-slate-800 hover:text-slate-200'
                }`}
              >
                <Icon size={16} />
                {item.label}
                {active && <ChevronRight size={14} className="ml-auto" />}
              </button>
            )
          })}
        </nav>

        <div className="p-3 border-t border-slate-800">
          <a href="http://localhost:8080" target="_blank" rel="noopener noreferrer"
            className="flex items-center gap-2 text-xs text-slate-500 hover:text-slate-300 transition-colors">
            <Radio size={12} /> Kafka UI → port 8080
          </a>
          <a href="http://localhost:8000/api/schema/swagger-ui/" target="_blank" rel="noopener noreferrer"
            className="flex items-center gap-2 text-xs text-slate-500 hover:text-slate-300 transition-colors mt-1">
            <BookOpen size={12} /> Swagger Docs → port 8000
          </a>
        </div>
      </aside>

      {/* Overlay */}
      {sidebarOpen && (
        <div className="fixed inset-0 z-40 bg-black/50 lg:hidden" onClick={() => setSidebarOpen(false)} />
      )}

      {/* Main */}
      <main className="flex-1 flex flex-col overflow-hidden">
        {/* Top bar */}
        <header className="h-14 bg-slate-900 border-b border-slate-800 flex items-center px-4 gap-3 flex-shrink-0">
          <button onClick={() => setSidebarOpen(true)} className="lg:hidden text-slate-400 hover:text-white">
            <Menu size={20} />
          </button>
          <div>
            <span className="text-sm font-semibold text-slate-200">
              {NAV.find(n => n.id === page)?.label || 'Dashboard'}
            </span>
          </div>
          <div className="ml-auto flex items-center gap-2">
            <span className="text-xs text-slate-500 hidden sm:block">
              Backend: <span className="text-green-400">:8000</span>
            </span>
            <span className="text-xs text-slate-500 hidden sm:block">
              Kafka UI: <span className="text-orange-400">:8080</span>
            </span>
          </div>
        </header>

        {/* Page content */}
        <div className="flex-1 overflow-y-auto p-4 md:p-6">
          <PageComponent />
        </div>
      </main>
    </div>
  )
}
