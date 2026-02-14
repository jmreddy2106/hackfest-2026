CREATE KEYSPACE IF NOT EXISTS hospital 
    WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

USE hospital;

CREATE TABLE IF NOT EXISTS insights (
    window_start     timestamp,
    department       text,
    avg_occupancy    double,
    max_occupancy    double,
    alert            text,
    avg_wait_time    double,
    staff_ratio      double,
    incident_count   int,
    update_time      timestamp,
    PRIMARY KEY ((window_start), department)
) WITH CLUSTERING ORDER BY (department ASC);

CREATE TABLE IF NOT EXISTS raw_events (
    id              uuid PRIMARY KEY,
    event_time      timestamp,
    ingest_time     timestamp,
    department      text,
    event_type      text,
    
    patient_id      text,
    bed_id          text,
    wait_duration   int,
    
    bed_occupancy   int,
    
    staff_id        text,
    staff_count     int,
    patient_load    int,
    
    equipment_type  text,
    equipment_id    text,
    equipment_status text,
    
    incident_type   text,
    severity        text,
    
    location        text,
    value           double,
    
    source_system   text
);