import axios from 'axios'

const BASE = import.meta.env.VITE_API_BASE_URL || 'http://localhost:8000'

const api = axios.create({
  baseURL: BASE,
  timeout: 30000,
  headers: { 'Content-Type': 'application/json' },
})

// ── KAFKA ─────────────────────────────────────
export const kafkaApi = {
  getConcepts: () => api.get('/api/kafka/concepts/'),
  listTopics: () => api.get('/api/kafka/topics/'),
  createTopic: (data) => api.post('/api/kafka/topics/', data),
  deleteTopic: (name) => api.delete(`/api/kafka/topics/${name}/`),
  describeTopic: (name) => api.get(`/api/kafka/topics/${name}/`),
  getTopicOffsets: (name) => api.get(`/api/kafka/topics/${name}/offsets/`),

  produce: (data) => api.post('/api/kafka/produce/', data),
  produceBatch: (data) => api.post('/api/kafka/produce/batch/', data),
  produceAsync: (data) => api.post('/api/kafka/produce/async/', data),

  consume: (data) => api.post('/api/kafka/consume/', data),
  seekOffset: (data) => api.post('/api/kafka/consume/seek/', data),

  listConsumerGroups: () => api.get('/api/kafka/consumer-groups/'),
  describeConsumerGroup: (id) => api.get(`/api/kafka/consumer-groups/${id}/`),
}

// ── CASSANDRA ─────────────────────────────────
export const cassandraApi = {
  getConcepts: () => api.get('/api/cassandra/concepts/'),
  getClusterInfo: () => api.get('/api/cassandra/cluster/'),
  getTableInfo: (name) => api.get(`/api/cassandra/tables/${name}/`),

  listOrders: (limit = 50) => api.get(`/api/cassandra/orders/?limit=${limit}`),
  createOrder: (data) => api.post('/api/cassandra/orders/', data),
  getOrder: (id) => api.get(`/api/cassandra/orders/${id}/`),
  updateOrderStatus: (id, status) => api.patch(`/api/cassandra/orders/${id}/`, { status }),
  updateOrderLWT: (id, data) => api.patch(`/api/cassandra/orders/${id}/lwt/`, data),
  deleteOrder: (id) => api.delete(`/api/cassandra/orders/${id}/`),
  getOrdersByUser: (userId) => api.get(`/api/cassandra/orders/user/${userId}/`),

  batchOrders: (data) => api.post('/api/cassandra/batch/orders/', data),

  createSession: (data) => api.post('/api/cassandra/sessions/', data),
  getSession: (id) => api.get(`/api/cassandra/sessions/${id}/`),

  logAudit: (data) => api.post('/api/cassandra/audit/', data),
  getAuditLog: (entityType, entityId) =>
    api.get(`/api/cassandra/audit/?entity_type=${entityType}&entity_id=${entityId}`),

  incrementCounter: (data) => api.post('/api/cassandra/counters/', data),
  getCounter: (pageId, counterKey) =>
    api.get(`/api/cassandra/counters/?page_id=${pageId}&counter_key=${counterKey}`),

  getKafkaEvents: (topic, partition = 0, limit = 20) =>
    api.get(`/api/cassandra/kafka-events/?topic=${topic}&partition=${partition}&limit=${limit}`),

  executeCQL: (data) => api.post('/api/cassandra/cql/', data),
}

// ── MONITORING ────────────────────────────────
export const monitoringApi = {
  health: () => api.get('/api/monitoring/health/'),
  kafkaMetrics: () => api.get('/api/monitoring/kafka/'),
  cassandraMetrics: () => api.get('/api/monitoring/cassandra/'),
  consumerLag: () => api.get('/api/monitoring/consumer-lag/'),
  reference: () => api.get('/api/monitoring/reference/'),
}

export default api
