"""Ключевые SQL-запросы для замера (слой, близкий к метрикам дашбордов).

Запросы отражают реальную аналитическую нагрузку пайплайна EduFlow:
агрегации по событиям, join-ы node_added↔grade_assigned, топы bottleneck,
риск по давности активности, AI-корректировки, нагрузка преподавателей.
"""

from __future__ import annotations


QUERIES: dict[str, str] = {
    "level_dist": """
SELECT new_level AS level, count() AS students_cnt
FROM eduflow.level_changed
GROUP BY new_level
ORDER BY new_level
""",
    "completion_week": """
SELECT
  toStartOfWeek(na.ts) AS week_start,
  count() AS nodes_appeared,
  countIf(ga.student_id != 0) AS nodes_completed
FROM eduflow.node_added AS na
LEFT JOIN (
  SELECT student_id, node_id, any(student_id) AS sid
  FROM eduflow.grade_assigned
  GROUP BY student_id, node_id
) AS ga ON na.student_id = ga.student_id AND na.node_id = ga.node_id
GROUP BY week_start
ORDER BY week_start
""",
    "time_to_result": """
SELECT
  tn.check_method,
  avg(dateDiff('day', na.ts, ga.ts)) AS avg_days,
  quantile(0.5)(dateDiff('day', na.ts, ga.ts)) AS median_days,
  count() AS samples
FROM eduflow.node_added AS na
INNER JOIN eduflow.grade_assigned AS ga
  ON na.student_id = ga.student_id AND na.node_id = ga.node_id
INNER JOIN eduflow.template_nodes AS tn ON na.node_id = tn.node_id
GROUP BY tn.check_method
ORDER BY tn.check_method
""",
    "bottleneck": """
SELECT
  tn.node_id,
  any(tn.title) AS node_title,
  any(tn.check_method) AS check_method,
  quantile(0.5)(dateDiff('day', na.ts, ga.ts)) AS median_days,
  avg(ga.grade) AS avg_grade,
  countIf(ga.grade = 1) / count() AS low_level_rate,
  count() AS samples
FROM eduflow.node_added AS na
INNER JOIN eduflow.grade_assigned AS ga
  ON na.student_id = ga.student_id AND na.node_id = ga.node_id
INNER JOIN eduflow.template_nodes AS tn ON na.node_id = tn.node_id
GROUP BY tn.node_id
ORDER BY median_days DESC, low_level_rate DESC
LIMIT 30
""",
    "risk_group": """
WITH last_act AS (
  SELECT student_id, max(ts) AS last_ts
  FROM eduflow.student_activity
  GROUP BY student_id
)
SELECT
  s.group_id,
  countIf(dateDiff('day', coalesce(la.last_ts, toDateTime('1970-01-01')), now('UTC')) >= 21) AS risk_students,
  count() AS total_students,
  if(total_students = 0, 0, risk_students / total_students) AS risk_share
FROM eduflow.students AS s
LEFT JOIN last_act AS la ON s.student_id = la.student_id
GROUP BY s.group_id
ORDER BY risk_share DESC
""",
    "grades_method": """
SELECT
  method,
  count() AS grades_cnt,
  avg(grade) AS avg_grade,
  quantile(0.5)(grade) AS median_grade
FROM eduflow.grade_assigned
GROUP BY method
ORDER BY method
""",
    "avg_grade_node": """
SELECT
  node_id,
  count() AS grades_cnt,
  avg(grade) AS avg_grade
FROM eduflow.grade_assigned
GROUP BY node_id
ORDER BY avg_grade ASC
LIMIT 50
""",
    "ai_correction": """
SELECT
  count() AS ai_grades,
  countIf(c.student_id != 0) AS corrected_cnt,
  if(ai_grades = 0, 0, corrected_cnt / ai_grades) AS correction_rate,
  avgIf(abs(toInt16(c.new_grade) - toInt16(c.old_grade)), c.student_id != 0) AS avg_abs_delta
FROM eduflow.grade_assigned AS g
LEFT JOIN eduflow.grade_corrected AS c
  ON g.student_id = c.student_id AND g.node_id = c.node_id AND g.roadmap_id = c.roadmap_id
WHERE g.source = 'ai'
""",
    "teacher_load": """
SELECT
  teacher_id,
  uniqExact(roadmap_id) AS roadmaps_cnt
FROM eduflow.teacher_assignment
WHERE action = 'assigned'
GROUP BY teacher_id
ORDER BY roadmaps_cnt DESC
LIMIT 50
""",
    "full_scan_grades": """
SELECT
  count() AS cnt,
  avg(grade) AS avg_grade,
  min(ts) AS min_ts,
  max(ts) AS max_ts
FROM eduflow.grade_assigned
""",
}
