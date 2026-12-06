-- Runs once, when the postgres data volume is first created (D38, D51).
-- DEMO-ONLY credentials: each password equals its role name. Never reuse outside this demo.
-- To change anything here: docker compose down -v

CREATE ROLE tasks_svc        LOGIN PASSWORD 'tasks_svc';
CREATE ROLE notification_svc LOGIN PASSWORD 'notification_svc';
CREATE ROLE feed_svc         LOGIN PASSWORD 'feed_svc';
CREATE ROLE analytics_svc    LOGIN PASSWORD 'analytics_svc';

CREATE DATABASE tasks_db        OWNER tasks_svc;
CREATE DATABASE notification_db OWNER notification_svc;
CREATE DATABASE feed_db         OWNER feed_svc;
CREATE DATABASE analytics_db    OWNER analytics_svc;

-- Only the owning role may connect to each database.
REVOKE ALL ON DATABASE tasks_db        FROM PUBLIC;
REVOKE ALL ON DATABASE notification_db FROM PUBLIC;
REVOKE ALL ON DATABASE feed_db         FROM PUBLIC;
REVOKE ALL ON DATABASE analytics_db    FROM PUBLIC;
