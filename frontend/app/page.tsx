"use client";

import { useEffect, useState, useCallback, useMemo } from "react";
import {
  RefreshCw,
  RotateCcw,
  Search,
  Send,
  AlertCircle,
  CheckCircle2,
  Clock,
  Inbox,
  Copy,
  Check,
} from "lucide-react";

const API_BASE = "http://localhost:8080/api/v1/events";

interface Metrics {
  totalEvents: number;
  processed: number;
  retrying: number;
  deadLettered: number;
  received: number;
  pendingOutbox: number;
}

interface EventItem {
  eventId: string;
  idempotencyKey: string;
  eventType: string;
  topic: string;
  sourceService: string;
  payload: string;
  status: string;
  createdAt: string;
  updatedAt: string;
}

export default function EventMeshDashboard() {
  const [metrics, setMetrics] = useState<Metrics | null>(null);
  const [events, setEvents] = useState<EventItem[]>([]);
  const [statusFilter, setStatusFilter] = useState<string>("ALL");
  const [searchQuery, setSearchQuery] = useState<string>("");
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [loading, setLoading] = useState<boolean>(false);
  const [replayingId, setReplayingId] = useState<string | null>(null);
  const [copied, setCopied] = useState<boolean>(false);

  const fetchData = useCallback(async () => {
    try {
      const [metricsRes, eventsRes] = await Promise.all([
        fetch(`${API_BASE}/metrics`),
        fetch(statusFilter === "ALL" ? API_BASE : `${API_BASE}?status=${statusFilter}`),
      ]);
      if (metricsRes.ok) setMetrics(await metricsRes.json());
      if (eventsRes.ok) {
        const data: EventItem[] = await eventsRes.json();
        setEvents(data);
        setSelectedId((prev) => prev ?? (data.length > 0 ? data[0].eventId : null));
      }
    } catch (err) {
      console.error("Failed to fetch from EventMesh backend:", err);
    }
  }, [statusFilter]);

  useEffect(() => {
    fetchData();
    const interval = setInterval(fetchData, 3000);
    return () => clearInterval(interval);
  }, [fetchData]);

  const filteredEvents = useMemo(() => {
    if (!searchQuery.trim()) return events;
    const q = searchQuery.toLowerCase();
    return events.filter(
      (e) =>
        e.idempotencyKey.toLowerCase().includes(q) ||
        e.eventType.toLowerCase().includes(q) ||
        e.topic.toLowerCase().includes(q) ||
        e.eventId.toLowerCase().includes(q)
    );
  }, [events, searchQuery]);

  const selectedEvent = useMemo(
    () => events.find((e) => e.eventId === selectedId) || filteredEvents[0] || null,
    [events, selectedId, filteredEvents]
  );

  const sendTestEvent = async (type: "ORDER" | "PAYMENT" | "NOTIFICATION" | "FAIL") => {
    setLoading(true);
    const id = Math.floor(1000 + Math.random() * 9000);
    const payloadMap = {
      ORDER: {
        idempotencyKey: `ord-${id}`,
        eventType: "ORDER_CREATED",
        sourceService: "checkout-service",
        payload: { orderId: id, amount: 1499 },
      },
      PAYMENT: {
        idempotencyKey: `pay-${id}`,
        eventType: "PAYMENT_COMPLETED",
        sourceService: "payment-service",
        payload: { paymentId: id, status: "SUCCESS" },
      },
      NOTIFICATION: {
        idempotencyKey: `notif-${id}`,
        eventType: "NOTIFICATION_SEND",
        sourceService: "notification-service",
        payload: { userId: id, channel: "EMAIL" },
      },
      FAIL: {
        idempotencyKey: `fail-${id}`,
        eventType: "ORDER_CREATED",
        sourceService: "checkout-service",
        payload: { orderId: id, amount: 999, simulateFailure: true },
      },
    };

    try {
      const res = await fetch(API_BASE, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payloadMap[type]),
      });
      if (res.ok) {
        const created = await res.json();
        setSelectedId(created.eventId);
        fetchData();
      }
    } finally {
      setLoading(false);
    }
  };

  const handleReplay = async (eventId: string) => {
    setReplayingId(eventId);
    try {
      const res = await fetch(`${API_BASE}/${eventId}/replay`, { method: "POST" });
      if (res.ok) fetchData();
    } finally {
      setReplayingId(null);
    }
  };

  const formatJson = (raw: string) => {
    try {
      return JSON.stringify(JSON.parse(raw), null, 2);
    } catch {
      return raw;
    }
  };

  const copyPayload = (raw: string) => {
    navigator.clipboard.writeText(formatJson(raw));
    setCopied(true);
    setTimeout(() => setCopied(false), 1500);
  };

  const statusPill = (status: string) => {
    const map: Record<string, string> = {
      PROCESSED: "bg-emerald-50 text-emerald-700 border-emerald-200",
      RETRYING: "bg-amber-50 text-amber-700 border-amber-200",
      DEAD_LETTERED: "bg-rose-50 text-rose-700 border-rose-200",
      RECEIVED: "bg-slate-100 text-slate-700 border-slate-200",
      PUBLISHED: "bg-blue-50 text-blue-700 border-blue-200",
      REPLAYED: "bg-purple-50 text-purple-700 border-purple-200",
    };
    return (
      <span
        className={`inline-flex items-center px-2 py-0.5 text-[11px] font-medium rounded border ${
          map[status] || "bg-gray-100 text-gray-700 border-gray-200"
        }`}
      >
        {status}
      </span>
    );
  };

  return (
    <div className="min-h-screen bg-[#F7F8FA] text-neutral-900 font-sans">
      {/* Top Navbar */}
      <header className="bg-white border-b border-neutral-200 sticky top-0 z-10">
        <div className="max-w-7xl mx-auto px-6 h-14 flex items-center justify-between">
          <div className="flex items-center gap-3">
            <div className="w-7 h-7 rounded-md bg-neutral-900 text-white flex items-center justify-center font-bold text-xs">
              EM
            </div>
            <div>
              <h1 className="text-sm font-semibold text-neutral-900 leading-none">
                EventMesh
              </h1>
              <p className="text-[11px] text-neutral-500 mt-0.5">
                Kafka Outbox & DLQ Inspector
              </p>
            </div>
          </div>

          <div className="flex items-center gap-2">
            <span className="hidden sm:inline-block text-xs text-neutral-500 mr-1">
              Simulate:
            </span>
            <button
              disabled={loading}
              onClick={() => sendTestEvent("ORDER")}
              className="px-2.5 py-1.5 text-xs font-medium bg-white hover:bg-neutral-50 text-neutral-700 border border-neutral-200 rounded-md transition"
            >
              + Order
            </button>
            <button
              disabled={loading}
              onClick={() => sendTestEvent("PAYMENT")}
              className="px-2.5 py-1.5 text-xs font-medium bg-white hover:bg-neutral-50 text-neutral-700 border border-neutral-200 rounded-md transition"
            >
              + Payment
            </button>
            <button
              disabled={loading}
              onClick={() => sendTestEvent("NOTIFICATION")}
              className="px-2.5 py-1.5 text-xs font-medium bg-white hover:bg-neutral-50 text-neutral-700 border border-neutral-200 rounded-md transition"
            >
              + Notify
            </button>
            <button
              disabled={loading}
              onClick={() => sendTestEvent("FAIL")}
              className="px-2.5 py-1.5 text-xs font-medium bg-rose-50 hover:bg-rose-100 text-rose-700 border border-rose-200 rounded-md transition"
            >
              + Fault
            </button>
            <button
              onClick={fetchData}
              className="ml-1 p-1.5 text-neutral-500 hover:text-neutral-900 hover:bg-neutral-100 rounded-md border border-transparent hover:border-neutral-200 transition"
              title="Refresh"
            >
              <RefreshCw className="w-4 h-4" />
            </button>
          </div>
        </div>
      </header>

      <main className="max-w-7xl mx-auto px-6 py-6 space-y-5">
        {/* Compact Summary Row */}
        <div className="grid grid-cols-2 sm:grid-cols-5 gap-3">
          <SummaryCard
            label="Total Events"
            value={metrics?.totalEvents ?? 0}
            icon={<Inbox className="w-4 h-4 text-neutral-400" />}
          />
          <SummaryCard
            label="Processed"
            value={metrics?.processed ?? 0}
            icon={<CheckCircle2 className="w-4 h-4 text-emerald-600" />}
          />
          <SummaryCard
            label="Retrying"
            value={metrics?.retrying ?? 0}
            icon={<Clock className="w-4 h-4 text-amber-600" />}
          />
          <SummaryCard
            label="Dead Lettered"
            value={metrics?.deadLettered ?? 0}
            icon={<AlertCircle className="w-4 h-4 text-rose-600" />}
          />
          <SummaryCard
            label="Pending Outbox"
            value={metrics?.pendingOutbox ?? 0}
            icon={<Send className="w-4 h-4 text-blue-600" />}
          />
        </div>

        {/* Split-Pane Workbench */}
        <div className="grid grid-cols-1 lg:grid-cols-12 gap-5 items-start">
          {/* Left Pane: Event Stream */}
          <div className="lg:col-span-7 bg-white border border-neutral-200 rounded-lg overflow-hidden shadow-[0_1px_2px_rgba(0,0,0,0.03)]">
            {/* Search & Filter Header */}
            <div className="p-3 border-b border-neutral-200 space-y-2.5 bg-neutral-50/50">
              <div className="relative">
                <Search className="w-3.5 h-3.5 text-neutral-400 absolute left-3 top-1/2 -translate-y-1/2" />
                <input
                  type="text"
                  value={searchQuery}
                  onChange={(e) => setSearchQuery(e.target.value)}
                  placeholder="Search by key, topic, or event type..."
                  className="w-full pl-8 pr-3 py-1.5 text-xs bg-white border border-neutral-200 rounded-md focus:outline-none focus:border-neutral-400"
                />
              </div>
              <div className="flex flex-wrap gap-1">
                {["ALL", "PROCESSED", "RETRYING", "DEAD_LETTERED", "RECEIVED"].map((st) => (
                  <button
                    key={st}
                    onClick={() => setStatusFilter(st)}
                    className={`px-2.5 py-1 rounded text-[11px] font-medium transition ${
                      statusFilter === st
                        ? "bg-neutral-900 text-white"
                        : "text-neutral-600 hover:bg-neutral-200/70"
                    }`}
                  >
                    {st === "DEAD_LETTERED" ? "DLQ" : st}
                  </button>
                ))}
              </div>
            </div>

            {/* Scrollable Event List */}
            <div className="divide-y divide-neutral-100 max-h-[540px] overflow-y-auto">
              {filteredEvents.length === 0 ? (
                <div className="py-16 text-center text-xs text-neutral-400">
                  No matching events found.
                </div>
              ) : (
                filteredEvents.map((ev) => {
                  const active = selectedEvent?.eventId === ev.eventId;
                  return (
                    <div
                      key={ev.eventId}
                      onClick={() => setSelectedId(ev.eventId)}
                      className={`px-4 py-3 cursor-pointer transition flex items-center justify-between gap-3 ${
                        active
                          ? "bg-blue-50/60 border-l-2 border-l-neutral-900"
                          : "hover:bg-neutral-50 border-l-2 border-l-transparent"
                      }`}
                    >
                      <div className="min-w-0">
                        <div className="flex items-center gap-2">
                          <span className="font-mono text-xs font-semibold text-neutral-900 truncate">
                            {ev.idempotencyKey}
                          </span>
                          <span className="text-[11px] text-neutral-400">•</span>
                          <span className="text-xs text-neutral-600 truncate">
                            {ev.eventType}
                          </span>
                        </div>
                        <div className="flex items-center gap-2 mt-1 text-[11px] font-mono text-neutral-400">
                          <span>{ev.topic}</span>
                          <span>•</span>
                          <span>{new Date(ev.createdAt).toLocaleTimeString()}</span>
                        </div>
                      </div>
                      <div className="shrink-0">{statusPill(ev.status)}</div>
                    </div>
                  );
                })
              )}
            </div>
          </div>

          {/* Right Pane: Event Inspector */}
          <div className="lg:col-span-5 bg-white border border-neutral-200 rounded-lg overflow-hidden shadow-[0_1px_2px_rgba(0,0,0,0.03)] sticky top-20">
            {!selectedEvent ? (
              <div className="p-12 text-center text-xs text-neutral-400">
                Select an event from the stream to inspect its payload.
              </div>
            ) : (
              <div>
                <div className="px-5 py-4 border-b border-neutral-200 flex items-start justify-between gap-3">
                  <div>
                    <div className="text-xs font-mono text-neutral-500">
                      {selectedEvent.idempotencyKey}
                    </div>
                    <h2 className="text-sm font-semibold text-neutral-900 mt-0.5">
                      {selectedEvent.eventType}
                    </h2>
                  </div>
                  {statusPill(selectedEvent.status)}
                </div>

                {/* Metadata Grid */}
                <div className="px-5 py-4 grid grid-cols-2 gap-y-3 gap-x-4 text-xs border-b border-neutral-100">
                  <div>
                    <div className="text-[11px] text-neutral-400">Topic</div>
                    <div className="font-mono text-neutral-800 mt-0.5">{selectedEvent.topic}</div>
                  </div>
                  <div>
                    <div className="text-[11px] text-neutral-400">Source Service</div>
                    <div className="font-mono text-neutral-800 mt-0.5">
                      {selectedEvent.sourceService}
                    </div>
                  </div>
                  <div className="col-span-2">
                    <div className="text-[11px] text-neutral-400">Event ID</div>
                    <div className="font-mono text-[11px] text-neutral-700 mt-0.5 break-all">
                      {selectedEvent.eventId}
                    </div>
                  </div>
                  <div>
                    <div className="text-[11px] text-neutral-400">Created</div>
                    <div className="text-neutral-700 mt-0.5">
                      {new Date(selectedEvent.createdAt).toLocaleString()}
                    </div>
                  </div>
                  <div>
                    <div className="text-[11px] text-neutral-400">Last Updated</div>
                    <div className="text-neutral-700 mt-0.5">
                      {new Date(selectedEvent.updatedAt).toLocaleString()}
                    </div>
                  </div>
                </div>

                {/* JSON Payload */}
                <div className="px-5 py-4">
                  <div className="flex items-center justify-between mb-2">
                    <span className="text-[11px] font-medium uppercase tracking-wider text-neutral-500">
                      JSON Payload
                    </span>
                    <button
                      onClick={() => copyPayload(selectedEvent.payload)}
                      className="inline-flex items-center gap-1 text-[11px] text-neutral-500 hover:text-neutral-900 transition"
                    >
                      {copied ? (
                        <>
                          <Check className="w-3 h-3 text-emerald-600" /> Copied
                        </>
                      ) : (
                        <>
                          <Copy className="w-3 h-3" /> Copy
                        </>
                      )}
                    </button>
                  </div>
                  <pre className="p-3.5 rounded-md bg-neutral-50 border border-neutral-200 font-mono text-xs text-neutral-800 overflow-x-auto leading-relaxed">
                    {formatJson(selectedEvent.payload)}
                  </pre>
                </div>

                {/* DLQ Replay Footer */}
                {selectedEvent.status === "DEAD_LETTERED" && (
                  <div className="px-5 py-3.5 bg-rose-50/60 border-t border-rose-200 flex items-center justify-between gap-3">
                    <span className="text-xs text-rose-800">
                      Exhausted retries. Ready for manual replay.
                    </span>
                    <button
                      disabled={replayingId === selectedEvent.eventId}
                      onClick={() => handleReplay(selectedEvent.eventId)}
                      className="inline-flex items-center gap-1.5 px-3 py-1.5 bg-neutral-900 hover:bg-neutral-800 text-white text-xs font-medium rounded-md transition shrink-0"
                    >
                      <RotateCcw className="w-3.5 h-3.5" />
                      {replayingId === selectedEvent.eventId ? "Replaying..." : "Replay Event"}
                    </button>
                  </div>
                )}
              </div>
            )}
          </div>
        </div>
      </main>
    </div>
  );
}

function SummaryCard({
  label,
  value,
  icon,
}: {
  label: string;
  value: number;
  icon: React.ReactNode;
}) {
  return (
    <div className="bg-white border border-neutral-200 rounded-lg px-4 py-3.5 shadow-[0_1px_2px_rgba(0,0,0,0.03)]">
      <div className="flex items-center justify-between">
        <span className="text-xs text-neutral-500 font-medium">{label}</span>
        {icon}
      </div>
      <div className="text-2xl font-semibold text-neutral-900 tabular-nums mt-1.5">
        {value}
      </div>
    </div>
  );
}
