import React, { useState, useEffect } from "react";
import axios from "axios";

const departments = ["ER", "ICU", "General Ward", "Surgery", "Pediatrics"];

const Dashboard = () => {
  const [insights, setInsights] = useState([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState(null);
  const [department, setDepartment] = useState("ICU");

  const fetchInsights = async () => {
    try {
      setLoading(true);
      const response = await axios.get(
        `http://localhost:5000/api/insights?department=${encodeURIComponent(department)}`,
      );
      // Optional: sort by most recent window_start (assuming ISO string)
      const sorted = response.data.sort(
        (a, b) => new Date(b.window_start) - new Date(a.window_start),
      );
      setInsights(sorted);
      setLoading(false);
    } catch (err) {
      setError("Failed to load insights. Check Flask + Cassandra.");
      setLoading(false);
      console.error(err);
    }
  };

  useEffect(() => {
    fetchInsights();
    const interval = setInterval(fetchInsights, 8000); // faster polling for demo
    return () => clearInterval(interval);
  }, [department]);

  const getAlertStyle = (alert) => {
    if (!alert) return "bg-gray-100 border-gray-300 text-gray-800";
    if (alert.includes("Critical"))
      return "bg-red-100 border-red-500 text-red-900";
    if (alert.includes("Warning"))
      return "bg-yellow-100 border-yellow-500 text-yellow-900";
    return "bg-green-100 border-green-500 text-green-900";
  };

  const getSeverityColor = (value, type) => {
    if (type === "occupancy" && value > 90) return "text-red-700 font-bold";
    if (type === "occupancy" && value > 80) return "text-orange-700 font-bold";
    if (type === "wait" && value > 30) return "text-red-700 font-bold";
    if (type === "staff" && value > 6) return "text-red-700 font-bold";
    if (type === "incident" && value > 0) return "text-red-700 font-bold";
    return "text-gray-900";
  };

  if (loading) {
    return (
      <div className="flex items-center justify-center min-h-screen bg-gray-50 text-xl text-gray-600">
        Loading real-time hospital insights...
      </div>
    );
  }

  if (error) {
    return (
      <div className="flex items-center justify-center min-h-screen bg-gray-50 text-xl text-red-600">
        {error}
      </div>
    );
  }

  return (
    <div className="min-h-screen bg-gray-50 p-6 font-sans">
      <div className="max-w-7xl mx-auto">
        <header className="mb-10 text-center md:text-left">
          <h1 className="text-4xl md:text-5xl font-bold text-gray-800">
            Hospital Operations Control Center
          </h1>
          <p className="mt-3 text-gray-600 text-lg">
            Real-time insights • Patient flow • Beds • Staffing • Safety •
            Equipment
          </p>
        </header>

        <div className="mb-6 flex items-center gap-4">
          <label className="font-medium">Department:</label>
          <select
            value={department}
            onChange={(e) => setDepartment(e.target.value)}
            className="p-2 border rounded"
          >
            {departments.map((d) => (
              <option key={d} value={d}>
                {d}
              </option>
            ))}
          </select>
        </div>

        {insights.length === 0 ? (
          <div className="text-center py-16 text-gray-500 text-xl">
            No data yet — make sure data generator and Spark are running
          </div>
        ) : (
          <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-4 gap-6">
            {insights.map((insight, idx) => {
              const alert = insight.alert || "Normal";
              const occ = insight.avg_occupancy
                ? insight.avg_occupancy.toFixed(1)
                : "—";
              const wait = insight.avg_wait_time
                ? insight.avg_wait_time.toFixed(1)
                : "—";
              const staff = insight.staff_ratio
                ? insight.staff_ratio.toFixed(2)
                : "—";
              const incidents = insight.incident_count ?? 0;

              return (
                <div
                  key={idx}
                  className={`rounded-2xl shadow-md border-l-6 p-6 transition-all hover:shadow-xl hover:-translate-y-1 ${getAlertStyle(alert)}`}
                >
                  <div className="flex justify-between items-start mb-4">
                    <h3 className="text-xl font-bold text-gray-800">
                      {insight.department || "Hospital-wide"}
                    </h3>
                    <span
                      className={`px-3 py-1 rounded-full text-sm font-medium ${
                        alert.includes("Critical")
                          ? "bg-red-200 text-red-800"
                          : alert.includes("Warning")
                            ? "bg-yellow-200 text-yellow-800"
                            : "bg-green-200 text-green-800"
                      }`}
                    >
                      {alert}
                    </span>
                  </div>

                  <div className="space-y-4 text-sm">
                    <div className="flex justify-between">
                      <span className="text-gray-600">Avg Bed Occupancy</span>
                      <span
                        className={`text-lg font-semibold ${getSeverityColor(insight.avg_occupancy, "occupancy")}`}
                      >
                        {occ}%
                      </span>
                    </div>

                    <div className="flex justify-between">
                      <span className="text-gray-600">Peak Occupancy</span>
                      <span className="text-lg font-semibold text-gray-800">
                        {insight.max_occupancy
                          ? insight.max_occupancy.toFixed(1)
                          : "—"}
                        %
                      </span>
                    </div>

                    <div className="flex justify-between">
                      <span className="text-gray-600">Avg Wait Time</span>
                      <span
                        className={`text-lg font-semibold ${getSeverityColor(insight.avg_wait_time, "wait")}`}
                      >
                        {wait} min
                      </span>
                    </div>

                    <div className="flex justify-between">
                      <span className="text-gray-600">
                        Staff Ratio (pat/nurse)
                      </span>
                      <span
                        className={`text-lg font-semibold ${getSeverityColor(insight.staff_ratio, "staff")}`}
                      >
                        {staff}
                      </span>
                    </div>

                    <div className="flex justify-between">
                      <span className="text-gray-600">Incidents (window)</span>
                      <span
                        className={`text-lg font-semibold ${getSeverityColor(incidents, "incident")}`}
                      >
                        {incidents}
                      </span>
                    </div>

                    <div className="text-xs text-gray-500 pt-2 border-t border-gray-200">
                      Updated:{" "}
                      {insight.update_time
                        ? new Date(insight.update_time).toLocaleTimeString()
                        : "—"}
                    </div>
                  </div>

                  {/* Action hint */}
                  <div className="mt-5 text-sm italic text-gray-700 border-t pt-3">
                    {alert.includes("Critical") &&
                      "→ Immediate action: Redirect patients / call extra staff"}
                    {alert.includes("Warning") &&
                      "→ Monitor closely: Potential bottleneck detected"}
                    {alert === "Normal" &&
                      "→ Operations stable — continue standard protocol"}
                  </div>
                </div>
              );
            })}
          </div>
        )}
      </div>
    </div>
  );
};

export default Dashboard;
