/**
 * Default cap on concurrently in-flight runs of one spawn-mode schedule.
 *
 * Lives here because two modules need it and they must agree: the adapter
 * substitutes it when the column is NULL so the schedule view reports an
 * *effective* value, and the manager uses it when resolving the cap it enforces.
 * Two separate literals would let the reported value drift from the enforced one.
 *
 * 1 reproduces the mutual exclusion inline mode had for free (its cron row was
 * `running` and therefore not claimable).
 */
const DEFAULT_MAX_INSTANCES = 1;

// MySQL returns BIGINT columns such as id/next_run_time as strings under the
// unified fibjs type contract; PostgreSQL does the same for BIGSERIAL and
// lastval().  The public fib-flow API exposes these as numbers, so normalize
// only when the value is exactly representable.
const TASK_NUMERIC_FIELDS = [
    'id',
    'created_at',
    'next_run_time',
    'last_active_time',
    'last_event_time',
    'stage',
    'timeout',
    'retry_count',
    'max_retries',
    'retry_interval',
    'retention_expire_time',
    'max_instances',
    'root_id',
    'parent_id',
    'total_children',
    'completed_children',
    'start_time'
];

function toSafeNumber(value) {
    if (typeof value !== 'string' || value.trim() === '') {
        return value;
    }

    const numeric = Number(value);
    return Number.isSafeInteger(numeric) ? numeric : value;
}

function normalizeNumericFields(row, fields) {
    if (!row || typeof row !== 'object') {
        return row;
    }

    for (const field of fields) {
        if (Object.prototype.hasOwnProperty.call(row, field)) {
            row[field] = toSafeNumber(row[field]);
        }
    }

    return row;
}

/**
 * Parse task payload and result based on task status
 * For completed tasks, parse result as JSON
 * For other statuses, handle subtask returns
 * @param {object} task - Task object to parse
 * @returns {object|null} Parsed task object
 */
function parseTask(task) {
    if (!task) return null;

    normalizeNumericFields(task, TASK_NUMERIC_FIELDS);

    // Parse the payload if it's stored as string
    if (typeof task.payload === 'string') {
        try {
            task.payload = JSON.parse(task.payload);
        } catch (e) {
            // Keep original payload if parsing fails
        }
    }

    // Parse the result based on task status
    if (task.status === 'completed' || task.stage === 0) {
        // For completed tasks, try to parse result as JSON
        if (typeof task.result === 'string') {
            try {
                task.result = JSON.parse(task.result);
            } catch (e) {
                // Keep original result if parsing fails
            }
        }
    } else {
        // For other statuses, process results as task returns
        if (typeof task.result === 'string' && task.result !== '') {
            try {
                const results = task.result.split('\n');
                task.result = [];

                for (let i = 0; i < results.length; i++) {
                    const matchs = results[i].match(/^(\d+)([:!])(.*)$/);
                    if (!matchs) continue;
                    // Extract task_id and result from the string
                    if (matchs[2] === '!') {
                        // If the result starts with '!', it's an error
                        task.result.push({
                            task_id: parseInt(matchs[1], 10),
                            error: JSON.parse(matchs[3])
                        });
                    } else if (matchs[2] === ':') {
                        // If the result starts with ':', it's a normal result
                        task.result.push({
                            task_id: parseInt(matchs[1], 10),
                            result: JSON.parse(matchs[3])
                        });
                    }
                }

                // Sort results by task_id for consistent ordering
                task.result.sort((a, b) => a.task_id - b.task_id);
            } catch (e) {
                // Keep original result if parsing fails
            }
        }
    }

    return task;
}

module.exports = {
    DEFAULT_MAX_INSTANCES,
    normalizeNumericFields,
    parseTask,
    toSafeNumber
};
