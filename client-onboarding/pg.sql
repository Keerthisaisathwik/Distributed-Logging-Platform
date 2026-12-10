-- SELECT * FROM public.client_environments

BEGIN;

DROP TABLE IF EXISTS user_subscriptions CASCADE;
DROP TABLE IF EXISTS ingestion_api_keys CASCADE;
DROP TABLE IF EXISTS environment_usage CASCADE;
DROP TABLE IF EXISTS client_environments CASCADE;
DROP TABLE IF EXISTS subscription_plans CASCADE;
DROP TABLE IF EXISTS clients CASCADE;

COMMIT;