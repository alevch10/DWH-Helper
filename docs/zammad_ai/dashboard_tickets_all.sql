-- Выполнить в PostgreSQL от имени владельца схемы приложения.
-- Старое представление v_dashboard_tickets остаётся без изменений.
-- Для прежнего состава обращений в Metabase выбрать ticket_scope = 'Основные'.
CREATE OR REPLACE VIEW zammad_ai.v_dashboard_tickets_all AS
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
FROM zammad_ai.tickets t
LEFT JOIN zammad_ai.classifications cl ON cl.ticket_id = t.id AND cl.status = 'done'
LEFT JOIN zammad_ai.categories c ON c.id = cl.category_id
LEFT JOIN zammad_ai.categories sc ON sc.id = cl.subcategory_id
LEFT JOIN zammad_ai.issue_topics i ON i.id=cl.issue_id AND i.active AND i.subcategory_id=sc.id;

-- При необходимости дать роли Metabase право SELECT на новое представление.
-- GRANT SELECT ON zammad_ai.v_dashboard_tickets_all TO metabase_reader;

SELECT ticket_scope, ticket_type, count(*) AS tickets
FROM zammad_ai.v_dashboard_tickets_all
GROUP BY ticket_scope, ticket_type
ORDER BY ticket_scope, tickets DESC;
