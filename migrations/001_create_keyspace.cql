CREATE KEYSPACE IF NOT EXISTS warehouse 
WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': '3'}
AND durable_writes = true;