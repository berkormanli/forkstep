#ifndef FORKSTEP_H
#define FORKSTEP_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct FsRunner FsRunner;
typedef struct FsSession FsSession;

/**
 * Create a new Forkstep runner handle.
 * store_uri: "memory://", local SQLite path (e.g. "./runs.db"), "s3://bucket/prefix", or "postgres://user:pass@host:5432/db".
 * config_json: optional JSON string overriding RunnerConfig fields (or NULL).
 */
FsRunner* fs_runner_new(const char* store_uri, const char* config_json);
void fs_runner_free(FsRunner* runner);
void fs_string_free(char* ptr);

/**
 * Session lifecycle and replay state-machine operations.
 * All functions returning char* return heap-allocated JSON strings that must be freed with fs_string_free.
 */
FsSession* fs_session_start(FsRunner* runner, const char* run_id, char** out_error_json);
char* fs_session_begin_step(FsSession* session, const char* name);
char* fs_session_complete_step(
    FsSession* session,
    const char* step_key,
    uint64_t seq,
    const char* payload_b64,
    int64_t started_at_ms,
    uint32_t attempt
);
char* fs_session_fail_step(
    FsSession* session,
    const char* step_key,
    const char* error_code,
    const char* message,
    int retryable,
    uint32_t attempt,
    int64_t started_at_ms
);
char* fs_session_now(FsSession* session);
char* fs_session_uuid(FsSession* session);
char* fs_session_record_metric(FsSession* session, const char* key, double value);
char* fs_session_sleep(FsSession* session, const char* name, uint64_t duration_ms);
char* fs_session_wait_for_signal(FsSession* session, const char* name, int64_t timeout_ms);
char* fs_session_finish(FsSession* session, const char* status, const char* error_code, const char* message);
void fs_session_free(FsSession* session);

/**
 * Runner-level operations.
 */
char* fs_runner_fork(FsRunner* runner, const char* source_run_id, const char* opts_json);
char* fs_runner_signal(FsRunner* runner, const char* run_id, const char* signal_name, const char* payload_b64);
char* fs_runner_inspect(FsRunner* runner, const char* run_id);
char* fs_runner_list_runs(FsRunner* runner);
char* fs_runner_list_due_runs(FsRunner* runner, uint64_t limit);
char* fs_runner_cancel(FsRunner* runner, const char* run_id, const char* reason);
char* fs_runner_delete(FsRunner* runner, const char* run_id, int force);
char* fs_runner_gc_blobs(FsRunner* runner, int64_t min_age_ms);
char* fs_session_version(FsSession* session, const char* change_id, uint32_t min_supported, uint32_t max_supported);
char* fs_session_begin_parallel_group(FsSession* session, const char* group_name);
char* fs_session_begin_parallel_branch(FsSession* session, const char* group_key, const char* branch_name);
char* fs_session_finish_parallel_group(FsSession* session, const char* group_key);

#ifdef __cplusplus
}
#endif

#endif /* FORKSTEP_H */
