import React, { useMemo } from "react";
import {
  DollarSignIcon,
  UsersIcon,
  EyeIcon,
  ServerIcon,
  ActivityIcon,
  AlertTriangleIcon,
  WifiIcon,
  WifiOffIcon,
} from "lucide-react";
import MetricCard from "./components/MetricCard";
import RealTimeChart from "./components/RealTimeChart";
import { useMultipleDataStreams } from "./hooks/useRealTimeData";

function App() {
  // Memoize the event types array to prevent infinite re-renders
  const eventTypes = useMemo(() => ["metrics", "sales", "users", "system"], []);

  // Subscribe to multiple data streams
  const { streams, isConnected, getLatestValue } =
    useMultipleDataStreams(eventTypes);

  // Get latest values for metric cards
  const latestRevenue = getLatestValue("sales", "revenue") || 0;
  const latestUsers = getLatestValue("users", "active_users") || 0;
  const latestPageViews = getLatestValue("metrics", "page_views") || 0;
  const latestCpuUsage = getLatestValue("system", "cpu_usage") || 0;

  // Calculate previous values for trend indicators
  const salesData = streams.sales || [];
  const previousRevenue =
    salesData.length > 1
      ? salesData[salesData.length - 2].revenue
      : latestRevenue;

  const usersData = streams.users || [];
  const previousUsers =
    usersData.length > 1
      ? usersData[usersData.length - 2].active_users
      : latestUsers;

  return (
    <div className="min-h-screen bg-gray-50">
      {/* Header */}
      <header className="bg-white shadow-sm border-b border-gray-200">
        <div className="max-w-7xl mx-auto px-4 sm:px-6 lg:px-8">
          <div className="flex justify-between items-center h-16">
            <div className="flex items-center">
              <ActivityIcon className="w-8 h-8 text-blue-600 mr-3" />
              <h1 className="text-xl font-semibold text-gray-900">
                Real-time Analytics Dashboard
              </h1>
            </div>

            {/* Connection Status */}
            <div className="flex items-center space-x-3">
              <div className="flex items-center space-x-2">
                {isConnected ? (
                  <>
                    <WifiIcon className="w-5 h-5 text-green-600" />
                    <span className="text-sm text-green-600 font-medium">
                      Connected
                    </span>
                    <div className="w-2 h-2 bg-green-500 rounded-full animate-pulse"></div>
                  </>
                ) : (
                  <>
                    <WifiOffIcon className="w-5 h-5 text-red-600" />
                    <span className="text-sm text-red-600 font-medium">
                      Disconnected
                    </span>
                    <div className="w-2 h-2 bg-red-500 rounded-full"></div>
                  </>
                )}
              </div>
            </div>
          </div>
        </div>
      </header>

      {/* Main Content */}
      <main className="max-w-7xl mx-auto px-4 sm:px-6 lg:px-8 py-8">
        {/* Metric Cards */}
        <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-4 gap-6 mb-8">
          <MetricCard
            title="Revenue"
            value={latestRevenue}
            previousValue={previousRevenue}
            unit="$"
            icon={<DollarSignIcon />}
            isLoading={!isConnected}
          />
          <MetricCard
            title="Active Users"
            value={latestUsers}
            previousValue={previousUsers}
            icon={<UsersIcon />}
            isLoading={!isConnected}
          />
          <MetricCard
            title="Page Views"
            value={latestPageViews}
            icon={<EyeIcon />}
            isLoading={!isConnected}
          />
          <MetricCard
            title="CPU Usage"
            value={latestCpuUsage}
            unit="%"
            icon={<ServerIcon />}
            isLoading={!isConnected}
          />
        </div>

        {/* Charts Grid */}
        <div className="grid grid-cols-1 lg:grid-cols-2 gap-6 mb-8">
          <RealTimeChart
            data={streams.sales || []}
            title="Revenue Over Time"
            dataKey="revenue"
            color="#10b981"
            height={350}
          />
          <RealTimeChart
            data={streams.users || []}
            title="Active Users"
            dataKey="active_users"
            color="#3b82f6"
            height={350}
          />
        </div>

        <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
          <RealTimeChart
            data={streams.metrics || []}
            title="Page Views per Minute"
            dataKey="page_views"
            color="#8b5cf6"
            height={350}
          />
          <RealTimeChart
            data={streams.system || []}
            title="System CPU Usage"
            dataKey="cpu_usage"
            color="#f59e0b"
            height={350}
          />
        </div>

        {/* Footer Info */}
        <div className="mt-12 bg-white rounded-lg shadow-sm border border-gray-200 p-6">
          <div className="grid grid-cols-1 md:grid-cols-3 gap-6">
            <div>
              <h3 className="text-lg font-semibold text-gray-900 mb-3">
                Data Pipeline
              </h3>
              <div className="space-y-2 text-sm text-gray-600">
                <div className="flex items-center space-x-2">
                  <div className="w-2 h-2 bg-blue-500 rounded-full"></div>
                  <span>Data Generator → Kafka</span>
                </div>
                <div className="flex items-center space-x-2">
                  <div className="w-2 h-2 bg-green-500 rounded-full"></div>
                  <span>Kafka → Apache Flink</span>
                </div>
                <div className="flex items-center space-x-2">
                  <div className="w-2 h-2 bg-purple-500 rounded-full"></div>
                  <span>Flink → Redis/PostgreSQL</span>
                </div>
                <div className="flex items-center space-x-2">
                  <div className="w-2 h-2 bg-orange-500 rounded-full"></div>
                  <span>WebSocket → React Dashboard</span>
                </div>
              </div>
            </div>

            <div>
              <h3 className="text-lg font-semibold text-gray-900 mb-3">
                Metrics
              </h3>
              <div className="space-y-2 text-sm text-gray-600">
                <p>• Real-time sales revenue tracking</p>
                <p>• User activity monitoring</p>
                <p>• Page view analytics</p>
                <p>• System performance metrics</p>
              </div>
            </div>

            <div>
              <h3 className="text-lg font-semibold text-gray-900 mb-3">
                Technology Stack
              </h3>
              <div className="space-y-2 text-sm text-gray-600">
                <p>
                  • <strong>Frontend:</strong> React + Chart.js
                </p>
                <p>
                  • <strong>Backend:</strong> Node.js + Socket.IO
                </p>
                <p>
                  • <strong>Stream Processing:</strong> Apache Flink
                </p>
                <p>
                  • <strong>Message Queue:</strong> Apache Kafka
                </p>
              </div>
            </div>
          </div>
        </div>
      </main>
    </div>
  );
}

export default App;
