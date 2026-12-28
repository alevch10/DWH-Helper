CREATE TABLE IF NOT EXISTS {schema}.taxonomy_runs (
    id bigserial PRIMARY KEY,
    request_key text UNIQUE,
    options jsonb NOT NULL,
    status text NOT NULL DEFAULT 'queued',
    total int NOT NULL DEFAULT 0,
    processed int NOT NULL DEFAULT 0,
    report jsonb,
    error text,
    started_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
-- Существующие темы остаются без даты до первой проверки.
ALTER TABLE {schema}.categories ADD COLUMN IF NOT EXISTS updated_at timestamptz;
ALTER TABLE {schema}.categories ALTER COLUMN updated_at SET DEFAULT now();
ALTER TABLE {schema}.taxonomy_runs ADD COLUMN IF NOT EXISTS topics jsonb;

CREATE TABLE IF NOT EXISTS {schema}.issue_topics (
    id bigserial PRIMARY KEY,
    subcategory_id int NOT NULL REFERENCES {schema}.categories(id),
    name text NOT NULL,
    kind text NOT NULL,
    recommendation text NOT NULL,
    run_id bigint NOT NULL REFERENCES {schema}.taxonomy_runs(id),
    active boolean NOT NULL DEFAULT true
);
CREATE UNIQUE INDEX IF NOT EXISTS issue_topics_name
    ON {schema}.issue_topics(subcategory_id, lower(name)) WHERE active;
ALTER TABLE {schema}.classifications ADD COLUMN IF NOT EXISTS issue_id bigint
    REFERENCES {schema}.issue_topics(id);
ALTER TABLE {schema}.classifications ADD COLUMN IF NOT EXISTS refinement_id bigint
    REFERENCES {schema}.taxonomy_runs(id);

-- Снимок без переписки. Одновременно очередь, предложения и журнал отката.
CREATE TABLE IF NOT EXISTS {schema}.classification_history (
    run_id bigint NOT NULL REFERENCES {schema}.taxonomy_runs(id),
    ticket_id bigint NOT NULL,
    category_id int NOT NULL,
    old_sub int, old_issue bigint, old_run bigint, old_version int,
    classified_at timestamptz NOT NULL,
    ticket_updated timestamptz,
    day date NOT NULL,
    reviewed boolean NOT NULL DEFAULT false,
    proposal jsonb,
    accepted boolean NOT NULL DEFAULT false,
    applied boolean NOT NULL DEFAULT false,
    new_sub int, new_issue bigint,
    PRIMARY KEY (run_id,ticket_id)
);
CREATE INDEX IF NOT EXISTS refinement_pending
    ON {schema}.classification_history(run_id,category_id,ticket_id) WHERE NOT reviewed;

-- Все обращения для фильтров Metabase. Прежняя выборка остаётся доступной ниже.
CREATE OR REPLACE VIEW {schema}.v_dashboard_tickets_all AS
SELECT t.id AS ticket_id,
       t.number,
       t.created_at,
       date_trunc('day', t.created_at)::date AS created_day,
       t.closed_at,
       t.state,
       t.priority,
       t.group_name,
       t.is_spam,
       t.is_tech,
       t.is_duplicate,
       COALESCE(t.is_digital_product, FALSE) AS is_digital_product,
       COALESCE(NULLIF(btrim(c.name), ''), 'Не определено') AS category,
       COALESCE(NULLIF(btrim(sc.name), ''), 'Не определено') AS subcategory,
       cl.exam_name,
       cl.problem,
       cl.resolved,
       t.first_contact_resolution,
       EXTRACT(EPOCH FROM (t.first_agent_response_at - t.created_at)) / 60.0 AS first_response_minutes,
       EXTRACT(EPOCH FROM (COALESCE(t.closed_at, CASE WHEN cl.resolved THEN cl.processed_at END) - t.created_at)) / 60.0 AS resolution_minutes,
       i.name AS issue,
       i.kind AS improvement_kind,
       i.recommendation,
       CASE
           WHEN t.app_version ~* '\mandroid\M' THEN 'Android'
           WHEN t.app_version ~* '\mios\M' THEN 'iOS'
           WHEN t.app_version ~* '\mweb\M' THEN 'Web'
           ELSE 'Не определена'
       END AS platform,
       substring(t.app_version FROM '^[[:space:]]*([0-9]+[.][0-9]+([.][0-9]+)*)') AS app_version,
       (t.is_spam OR t.is_tech OR t.is_duplicate) AS is_excluded,
       CASE
           WHEN t.is_spam THEN 'Спам'
           WHEN t.is_tech THEN 'Технические'
           WHEN t.is_duplicate THEN 'Дубликаты'
           WHEN t.is_spam IS NULL OR t.is_tech IS NULL OR t.is_duplicate IS NULL
               THEN 'Не определено'
           ELSE 'Основные'
       END AS ticket_scope,
       CASE t.is_digital_product
           WHEN TRUE THEN 'Да'
           WHEN FALSE THEN 'Нет'
           ELSE 'Не определено'
       END AS digital_product_filter,
       CASE t.first_contact_resolution
           WHEN TRUE THEN 'Да'
           WHEN FALSE THEN 'Нет'
           ELSE 'Не определено'
       END AS fcr_filter,
       CASE cl.resolved
           WHEN TRUE THEN 'Да'
           WHEN FALSE THEN 'Нет'
           ELSE 'Не определено'
       END AS resolved_filter,
       CASE t.is_spam
           WHEN TRUE THEN 'Да'
           WHEN FALSE THEN 'Нет'
           ELSE 'Не определено'
       END AS spam_filter,
       CASE t.is_duplicate
           WHEN TRUE THEN 'Да'
           WHEN FALSE THEN 'Нет'
           ELSE 'Не определено'
       END AS duplicate_filter,
       CASE t.is_tech
           WHEN TRUE THEN 'Да'
           WHEN FALSE THEN 'Нет'
           ELSE 'Не определено'
       END AS tech_filter,
       CASE WHEN NULLIF(btrim(c.name), '') IS NULL THEN 'Нет'
            ELSE 'Да' END AS classified_filter,
       COALESCE(NULLIF(btrim(t.raw->>'type'), ''), 'Не определено') AS ticket_type
FROM {schema}.tickets t
LEFT JOIN {schema}.classifications cl ON cl.ticket_id = t.id AND cl.status = 'done'
LEFT JOIN {schema}.categories c ON c.id = cl.category_id
LEFT JOIN {schema}.categories sc ON sc.id = cl.subcategory_id
LEFT JOIN {schema}.issue_topics i ON i.id=cl.issue_id AND i.active AND i.subcategory_id=sc.id;

-- При переходе существующего дашборда на фильтр сначала сохранить «Основные»
-- в Metabase. Затем можно открыть все строки без перепривязки карточек.
CREATE OR REPLACE VIEW {schema}.v_dashboard_tickets AS
SELECT * FROM {schema}.v_dashboard_tickets_all
WHERE NOT is_excluded OR EXISTS (
    SELECT 1 FROM {schema}.meta
    WHERE key='dashboard_include_excluded' AND value='true'
);

CREATE OR REPLACE VIEW {schema}.v_topic_metrics_weekly AS
WITH grouped AS (
    SELECT date_trunc('week',t.created_at AT TIME ZONE 'Europe/Moscow')::date AS week_start,
           cl.category_id, cl.subcategory_id, i.id AS issue_id,
           count(*) AS tickets, count(*) FILTER (WHERE cl.resolved IS FALSE) AS unresolved,
           count(*) FILTER (WHERE cl.resolved AND
               (cl.clarifying_questions IS NULL OR cl.clarifying_questions = '[]'::jsonb)) AS standard
    FROM {schema}.tickets t
    JOIN {schema}.classifications cl ON cl.ticket_id=t.id AND cl.status='done'
    LEFT JOIN {schema}.issue_topics i ON i.id=cl.issue_id AND i.active AND i.subcategory_id=cl.subcategory_id
    WHERE NOT (t.is_duplicate OR t.is_spam OR t.is_tech)
    GROUP BY 1,2,3,4
)
SELECT g.*, c.name AS category, sc.name AS subcategory, i.name AS issue,
       i.kind, i.recommendation, kb.status AS kb_status,
       coalesce(prev.tickets,0) AS previous_tickets,
       g.tickets-coalesce(prev.tickets,0) AS change_tickets,
       round(100.0*g.standard/g.tickets,1) AS standard_pct
FROM grouped g
LEFT JOIN grouped prev ON prev.week_start=g.week_start-7
    AND prev.category_id IS NOT DISTINCT FROM g.category_id
    AND prev.subcategory_id IS NOT DISTINCT FROM g.subcategory_id
    AND prev.issue_id IS NOT DISTINCT FROM g.issue_id
LEFT JOIN {schema}.categories c ON c.id=g.category_id
LEFT JOIN {schema}.categories sc ON sc.id=g.subcategory_id
LEFT JOIN {schema}.issue_topics i ON i.id=g.issue_id
LEFT JOIN {schema}.kb_articles kb ON kb.category_id=g.category_id
    AND kb.subcategory_id IS NOT DISTINCT FROM g.subcategory_id AND kb.status <> 'archived';
