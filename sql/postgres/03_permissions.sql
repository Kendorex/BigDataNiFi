CREATE USER metabase_reader WITH PASSWORD 'MetabaseReader123!';
GRANT CONNECT ON DATABASE lab_db TO metabase_reader;
GRANT USAGE ON SCHEMA public TO metabase_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO metabase_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO metabase_reader;
