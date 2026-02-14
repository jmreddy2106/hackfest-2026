from flask import Flask, jsonify
from flask_cors import CORS
from cassandra.cluster import Cluster
import os
import time

app = Flask(__name__)
CORS(app)

def connect_with_retry():
    host = os.getenv("CASSANDRA_HOSTS", "cassandra")
    while True:
        try:
            cluster = Cluster([host])
            session = cluster.connect()
            print("Connected to Cassandra!")
            return session
        except Exception as e:
            print("Cassandra not ready, retrying in 5 seconds...")
            time.sleep(5)


session = connect_with_retry()

# @app.route('/api/insights', methods=['GET'])
# def get_insights():
#     rows = session.execute("SELECT * FROM insights LIMIT 50")
#     result = [dict(row) for row in rows]
#     return jsonify(result)

@app.route('/api/insights', methods=['GET'])
def get_insights():
    rows = session.execute("""
        SELECT window_start, department, avg_occupancy, max_occupancy,
               avg_wait_time, staff_ratio, incident_count, alert, update_time
        FROM insights
        ORDER BY window_start DESC
        LIMIT 40
    """)
    result = [
        {
            "window_start": row.window_start.isoformat() if row.window_start else None,
            "department": row.department,
            "avg_occupancy": float(row.avg_occupancy) if row.avg_occupancy is not None else None,
            "max_occupancy": float(row.max_occupancy) if row.max_occupancy is not None else None,
            "avg_wait_time": float(row.avg_wait_time) if row.avg_wait_time is not None else None,
            "staff_ratio": float(row.staff_ratio) if row.staff_ratio is not None else None,
            "incident_count": int(row.incident_count) if row.incident_count is not None else 0,
            "alert": row.alert,
            "update_time": row.update_time.isoformat() if row.update_time else None,
        }
        for row in rows
    ]
    return jsonify(result)

@app.route('/health')
def health():
    return jsonify({"status": "ok"})

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000, debug=True)